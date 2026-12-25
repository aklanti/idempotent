//! The claim builders and the outcomes of claiming a key.

use std::fmt;
use std::time::Duration;

#[cfg(feature = "json")]
use serde::Serialize;
#[cfg(feature = "json")]
use serde::de::DeserializeOwned;

use crate::Cacheable;
use crate::CachedResponse;
use crate::ClaimGuard;
use crate::Fingerprint;
use crate::IdempotencyKey;
use crate::IdempotencyStore;
#[cfg(feature = "json")]
use crate::Json;
use crate::OwnedClaimGuard;
use crate::entry::ExistingEntry;
use crate::entry::IdempotencyEntry;
use crate::entry::ReplayOutcome;
use crate::fencing_token::FencingToken;
use crate::fencing_token::Rejection;
use crate::fingerprint::DefaultFingerprintStrategy;
use crate::fingerprint::FingerprintStrategy;
use crate::guard::CacheOutcome;
use crate::store::InsertResult;

/// The state of the builder without the fingerprint.
#[derive(Debug)]
pub struct NoFingerprint;

/// The state of the builder with the fingerprint.
#[derive(Debug)]
pub struct WithFingerprint(Fingerprint);

/// A builder for a claim.
#[must_use = "a claim builder does nothing until `try_insert` or `execute_or_replay` runs"]
pub struct ClaimBuilder<'store, S: IdempotencyStore, State = NoFingerprint> {
    store: &'store S,
    key: &'store IdempotencyKey,
    processing_ttl: Duration,
    keep_alive: Option<Duration>,
    state: State,
}

impl<S: IdempotencyStore, State> fmt::Debug for ClaimBuilder<'_, S, State> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimBuilder")
            .field("key", &self.key)
            .field("processing_ttl", &self.processing_ttl)
            .field("keep_alive", &self.keep_alive)
            .finish_non_exhaustive()
    }
}

impl<'store, S: IdempotencyStore> ClaimBuilder<'store, S, NoFingerprint> {
    pub(crate) const fn new(
        store: &'store S,
        key: &'store IdempotencyKey,
        processing_ttl: Duration,
    ) -> Self {
        Self {
            store,
            key,
            processing_ttl,
            keep_alive: None,
            state: NoFingerprint,
        }
    }

    /// Fingerprints the request with the default strategy.
    pub fn fingerprint(
        self,
        operation: &str,
        body: &[u8],
    ) -> ClaimBuilder<'store, S, WithFingerprint> {
        self.fingerprint_with(&DefaultFingerprintStrategy, operation, body)
    }

    /// Fingerprints the request with a custom strategy.
    pub fn fingerprint_with(
        self,
        strategy: &dyn FingerprintStrategy,
        operation: &str,
        body: &[u8],
    ) -> ClaimBuilder<'store, S, WithFingerprint> {
        self.with_fingerprint(strategy.compute(operation, body))
    }

    /// Uses a fingerprint computed elsewhere.
    pub fn with_fingerprint(
        self,
        fingerprint: Fingerprint,
    ) -> ClaimBuilder<'store, S, WithFingerprint> {
        ClaimBuilder {
            store: self.store,
            key: self.key,
            processing_ttl: self.processing_ttl,
            keep_alive: self.keep_alive,
            state: WithFingerprint(fingerprint),
        }
    }
}

impl<'store, S: IdempotencyStore, State> ClaimBuilder<'store, S, State> {
    /// Renews the processing lease while the side effect runs, up to the given ceiling.
    ///
    /// After the ceiling the lease lapses, and the next attempt can take the key. A completion
    /// that comes later still caches its response while the key is free. A side effect that blocks
    /// its thread also blocks the renewal. A guard from `try_insert` renews while its `run` drives
    /// the work.
    pub const fn keep_alive(mut self, ceiling: Duration) -> Self {
        self.keep_alive = Some(ceiling);
        self
    }
}

impl<'store, S: IdempotencyStore> ClaimBuilder<'store, S, WithFingerprint> {
    /// Claims the key, returning a [`ClaimGuard`] on success or the entry that already exists.
    ///
    /// If the store wrote the claim and its reply was lost, as after a timeout, the key stays
    /// claimed until the lease ends.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn try_insert(self) -> Result<ClaimOutcome<'store, S>, S::Error> {
        let WithFingerprint(fingerprint) = self.state;
        let entry = IdempotencyEntry::new(fingerprint, self.processing_ttl);
        let outcome = match self.store.try_insert(self.key, entry.clone()).await? {
            InsertResult::Claimed { fencing_token } => {
                let guard =
                    ClaimGuard::new(self.store, self.key, fencing_token, entry, self.keep_alive);
                ClaimOutcome::Claimed(guard)
            }
            InsertResult::Exists(existing) => ClaimOutcome::Exists {
                existing,
                fingerprint,
            },
        };
        Ok(outcome)
    }

    /// Claims the key and runs the side effect, or replays the cached response on a matching retry.
    ///
    /// The side effect runs with the claim's fencing token, and its response is cached for the
    /// key. A retry with the same fingerprint replays that response.
    ///
    /// With [`keep_alive`](Self::keep_alive) set, the processing lease is renewed while the side
    /// effect runs. If the claim lapsed anyway, the key is claimed again. If another attempt
    /// took it, the outcome is [`Fenced`](ExecutionOutcome::Fenced).
    ///
    /// Dropping the returned future before it completes leaves the claim in place until the
    /// processing TTL expires. A failed side effect leaves it to expire as well.
    ///
    /// When the store fails after the side effect ran, the error contains the response it produced.
    ///
    /// # Errors
    ///
    /// Returns an error if the side effect fails, or if a store operation fails.
    pub async fn execute_or_replay<Response, E, F, Fut>(
        self,
        completed_ttl: Duration,
        side_effect: F,
    ) -> Result<ExecutionOutcome<Response>, ExecutionError<S::Error, E>>
    where
        Response: Cacheable,
        F: FnOnce(FencingToken) -> Fut,
        Fut: Future<Output = Result<Response, E>>,
    {
        match self.try_insert().await.map_err(ExecutionError::Store)? {
            ClaimOutcome::Claimed(guard) => {
                let value = guard
                    .run(side_effect(guard.fencing_token()))
                    .await
                    .map_err(ExecutionError::SideEffect)?;
                let encoded = value
                    .to_response()
                    .map_err(|error| ExecutionError::Encode(error.into()))?;
                let cached = guard
                    .complete_or_reclaim(encoded.clone(), completed_ttl)
                    .await;
                cached_outcome(cached, value, encoded)
            }
            ClaimOutcome::Exists {
                existing,
                fingerprint,
            } => replayed(existing.replay(fingerprint)),
        }
    }
}

#[cfg(feature = "json")]
impl<'store, S: IdempotencyStore> ClaimBuilder<'store, S, WithFingerprint> {
    /// Takes a side effect that returns a value, cached as JSON in the response body.
    ///
    /// The same as returning [`Json`] from the side effect, without the wrapper at either end.
    pub const fn json(self) -> JsonClaimBuilder<'store, S> {
        JsonClaimBuilder { claim: self }
    }
}

/// A builder for a claim whose side effect produces a value rather than a response.
#[cfg(feature = "json")]
#[must_use = "a claim builder does nothing until `execute_or_replay` runs"]
pub struct JsonClaimBuilder<'store, S: IdempotencyStore> {
    claim: ClaimBuilder<'store, S, WithFingerprint>,
}

#[cfg(feature = "json")]
impl<S: IdempotencyStore> fmt::Debug for JsonClaimBuilder<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonClaimBuilder")
            .field("claim", &self.claim)
            .finish()
    }
}

#[cfg(feature = "json")]
impl<'store, S: IdempotencyStore> JsonClaimBuilder<'store, S> {
    /// Renews the processing lease while the side effect runs, up to the given ceiling.
    ///
    /// After the ceiling the lease lapses, and the next attempt can take the key.
    pub const fn keep_alive(self, ceiling: Duration) -> Self {
        Self {
            claim: self.claim.keep_alive(ceiling),
        }
    }

    /// Claims the key and runs the side effect, or replays the cached value on a matching retry.
    ///
    /// Behaves as [`ClaimBuilder::execute_or_replay`], except that the side effect returns a
    /// value rather than a response, and the value is cached as JSON.
    ///
    /// When the store fails after the side effect ran, the error contains the response it produced.
    ///
    /// # Errors
    ///
    /// Returns an error if the side effect fails, or if a store operation fails.
    pub async fn execute_or_replay<T, E, F, Fut>(
        self,
        completed_ttl: Duration,
        side_effect: F,
    ) -> Result<ExecutionOutcome<T>, ExecutionError<S::Error, E>>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(FencingToken) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let outcome = self
            .claim
            .execute_or_replay(completed_ttl, |token| async move {
                side_effect(token).await.map(Json)
            })
            .await?;
        Ok(outcome.map(|Json(value)| value))
    }
}

/// A builder for an owned claim.
///
/// # Examples
///
/// ```
/// # use std::time::Duration;
/// # use idempotent::CachedResponse;
/// # use idempotent::ExecutionOutcome;
/// # use idempotent::IdempotencyKey;
/// # use idempotent::IdempotencyStore;
/// # use idempotent::Metadata;
/// # use idempotent::memory::MemoryStore;
/// # async fn issue() -> std::io::Result<CachedResponse> {
/// #     Ok(CachedResponse::new(201, Metadata::new(), b"issued".to_vec().into()))
/// # }
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let store = MemoryStore::builder().try_build()?;
/// let key = IdempotencyKey::try_new("offer-8f21")?;
///
/// // The future owns its store and key and can run on another task.
/// let outcome = tokio::spawn(
///     store
///         .claim_owned(key, Duration::from_secs(30))
///         .fingerprint("POST /credentials/issue", b"{}")
///         .execute_or_replay(Duration::from_secs(60), |_token| issue()),
/// )
/// .await??;
/// assert!(matches!(outcome, ExecutionOutcome::Executed(_)));
/// # Ok(())
/// # }
/// ```
#[must_use = "a claim builder does nothing until `try_insert` or `execute_or_replay` runs"]
pub struct OwnedClaimBuilder<S: IdempotencyStore, State = NoFingerprint> {
    store: S,
    key: IdempotencyKey,
    processing_ttl: Duration,
    keep_alive: Option<Duration>,
    state: State,
}

impl<S: IdempotencyStore, State> fmt::Debug for OwnedClaimBuilder<S, State> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedClaimBuilder")
            .field("key", &self.key)
            .field("processing_ttl", &self.processing_ttl)
            .field("keep_alive", &self.keep_alive)
            .finish_non_exhaustive()
    }
}

impl<S: IdempotencyStore> OwnedClaimBuilder<S, NoFingerprint> {
    pub(crate) const fn new(store: S, key: IdempotencyKey, processing_ttl: Duration) -> Self {
        Self {
            store,
            key,
            processing_ttl,
            keep_alive: None,
            state: NoFingerprint,
        }
    }

    /// Fingerprints the request with the default strategy.
    pub fn fingerprint(
        self,
        operation: &str,
        body: &[u8],
    ) -> OwnedClaimBuilder<S, WithFingerprint> {
        self.fingerprint_with(&DefaultFingerprintStrategy, operation, body)
    }

    /// Fingerprints the request with a custom strategy.
    pub fn fingerprint_with(
        self,
        strategy: &dyn FingerprintStrategy,
        operation: &str,
        body: &[u8],
    ) -> OwnedClaimBuilder<S, WithFingerprint> {
        self.with_fingerprint(strategy.compute(operation, body))
    }

    /// Uses a fingerprint computed elsewhere.
    pub fn with_fingerprint(
        self,
        fingerprint: Fingerprint,
    ) -> OwnedClaimBuilder<S, WithFingerprint> {
        OwnedClaimBuilder {
            store: self.store,
            key: self.key,
            processing_ttl: self.processing_ttl,
            keep_alive: self.keep_alive,
            state: WithFingerprint(fingerprint),
        }
    }
}

impl<S: IdempotencyStore, State> OwnedClaimBuilder<S, State> {
    /// Renews the processing lease while the side effect runs, up to the given ceiling.
    ///
    /// After the ceiling the lease lapses, and the next attempt can take the key. A completion
    /// that comes later still caches its response while the key is free. A side effect that blocks
    /// its thread also blocks the renewal. A guard from `try_insert` renews while its `run` drives
    /// the work.
    pub const fn keep_alive(mut self, ceiling: Duration) -> Self {
        self.keep_alive = Some(ceiling);
        self
    }
}

impl<S: IdempotencyStore> OwnedClaimBuilder<S, WithFingerprint> {
    /// Claims the key, returning an [`OwnedClaimGuard`] on success or the entry that already
    /// exists.
    ///
    /// If the store wrote the claim and its reply was lost, as after a timeout, the key stays
    /// claimed until the lease ends.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn try_insert(self) -> Result<OwnedClaimOutcome<S>, S::Error> {
        let WithFingerprint(fingerprint) = self.state;
        let entry = IdempotencyEntry::new(fingerprint, self.processing_ttl);
        let outcome = match self.store.try_insert(&self.key, entry.clone()).await? {
            InsertResult::Claimed { fencing_token } => OwnedClaimOutcome::Claimed(
                OwnedClaimGuard::new(self.store, self.key, fencing_token, entry, self.keep_alive),
            ),
            InsertResult::Exists(existing) => OwnedClaimOutcome::Exists {
                existing,
                fingerprint,
            },
        };
        Ok(outcome)
    }

    /// Claims the key and runs the side effect, or replays the cached response on a matching
    /// retry.
    ///
    /// Behaves as [`ClaimBuilder::execute_or_replay`], except that the returned future owns its
    /// store and key, and can move across tasks and runtimes.
    ///
    /// When the store fails after the side effect ran, the error contains the response it produced.
    ///
    /// # Errors
    ///
    /// Returns an error if the side effect fails, or if a store operation fails.
    pub async fn execute_or_replay<Response, E, F, Fut>(
        self,
        completed_ttl: Duration,
        side_effect: F,
    ) -> Result<ExecutionOutcome<Response>, ExecutionError<S::Error, E>>
    where
        Response: Cacheable,
        F: FnOnce(FencingToken) -> Fut,
        Fut: Future<Output = Result<Response, E>>,
    {
        let claim = ClaimBuilder {
            store: &self.store,
            key: &self.key,
            processing_ttl: self.processing_ttl,
            keep_alive: self.keep_alive,
            state: self.state,
        };
        claim.execute_or_replay(completed_ttl, side_effect).await
    }
}

#[cfg(feature = "json")]
impl<S: IdempotencyStore> OwnedClaimBuilder<S, WithFingerprint> {
    /// Takes a side effect that returns a value, cached as JSON in the response body.
    ///
    /// The same as returning [`Json`] from the side effect, without the wrapper at either end.
    pub const fn json(self) -> OwnedJsonClaimBuilder<S> {
        OwnedJsonClaimBuilder { claim: self }
    }
}

/// A builder for an owned claim whose side effect produces a value rather than a response.
#[cfg(feature = "json")]
#[must_use = "a claim builder does nothing until `execute_or_replay` runs"]
pub struct OwnedJsonClaimBuilder<S: IdempotencyStore> {
    claim: OwnedClaimBuilder<S, WithFingerprint>,
}

#[cfg(feature = "json")]
impl<S: IdempotencyStore> fmt::Debug for OwnedJsonClaimBuilder<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedJsonClaimBuilder")
            .field("claim", &self.claim)
            .finish()
    }
}

#[cfg(feature = "json")]
impl<S: IdempotencyStore> OwnedJsonClaimBuilder<S> {
    /// Renews the processing lease while the side effect runs, up to the given ceiling.
    ///
    /// After the ceiling the lease lapses, and the next attempt can take the key.
    pub fn keep_alive(self, ceiling: Duration) -> Self {
        Self {
            claim: self.claim.keep_alive(ceiling),
        }
    }

    /// Claims the key and runs the side effect, or replays the cached value on a matching retry.
    ///
    /// Behaves as [`JsonClaimBuilder::execute_or_replay`], except that the returned future owns
    /// its store and key, and can move across tasks and runtimes.
    ///
    /// When the store fails after the side effect ran, the error contains the response it produced.
    ///
    /// # Errors
    ///
    /// Returns an error if the side effect fails, or if a store operation fails.
    pub async fn execute_or_replay<T, E, F, Fut>(
        self,
        completed_ttl: Duration,
        side_effect: F,
    ) -> Result<ExecutionOutcome<T>, ExecutionError<S::Error, E>>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(FencingToken) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let outcome = self
            .claim
            .execute_or_replay(completed_ttl, |token| async move {
                side_effect(token).await.map(Json)
            })
            .await?;
        Ok(outcome.map(|Json(value)| value))
    }
}

/// The outcome of a borrowed claim.
#[must_use = "a claimed key stays claimed until its lease ends"]
pub enum ClaimOutcome<'store, S: IdempotencyStore> {
    /// The key was claimed.
    Claimed(ClaimGuard<'store, S>),
    /// The key is already taken.
    Exists {
        /// The existing entry for the key.
        existing: ExistingEntry,
        /// This request's fingerprint, to compare with the entry's.
        fingerprint: Fingerprint,
    },
}

/// Owned [`ClaimOutcome`] returned by [`OwnedClaimBuilder::try_insert`].
#[must_use = "a claimed key stays claimed until its lease ends"]
pub enum OwnedClaimOutcome<S: IdempotencyStore> {
    /// The key was claimed.
    Claimed(OwnedClaimGuard<S>),
    /// The key is already taken.
    Exists {
        /// The existing entry for the key.
        existing: ExistingEntry,
        /// This request's fingerprint, to compare with the entry's.
        fingerprint: Fingerprint,
    },
}

impl<S: IdempotencyStore> fmt::Debug for ClaimOutcome<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Claimed(guard) => f.debug_tuple("Claimed").field(guard).finish(),
            Self::Exists {
                existing,
                fingerprint,
            } => f
                .debug_struct("Exists")
                .field("existing", existing)
                .field("fingerprint", fingerprint)
                .finish(),
        }
    }
}

impl<S: IdempotencyStore> fmt::Debug for OwnedClaimOutcome<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Claimed(guard) => f.debug_tuple("Claimed").field(guard).finish(),
            Self::Exists {
                existing,
                fingerprint,
            } => f
                .debug_struct("Exists")
                .field("existing", existing)
                .field("fingerprint", fingerprint)
                .finish(),
        }
    }
}

/// Result of [`ClaimBuilder::execute_or_replay`] and [`OwnedClaimBuilder::execute_or_replay`].
///
/// `Response` is what the side effect produced, a [`CachedResponse`] unless the side effect
/// returned another [`Cacheable`] payload.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "the outcome says whether the side effect ran and whether its response is cached"]
pub enum ExecutionOutcome<Response = CachedResponse> {
    /// First time execution of the side effect and its response was cached.
    Executed(Response),
    /// The side effect ran, but the store rejected the completion and did not cache the response.
    Fenced {
        /// The reason the store rejected the completion.
        rejection: Rejection,
        /// The response the side effect produced.
        response: Response,
        /// The outcome a retry gets, when another attempt owns the key.
        replay: Option<ReplayOutcome>,
    },
    /// The cached response was replayed.
    Replayed(Response),
    /// Another request with the key is still in flight.
    InFlight,
    /// A different request reused the key.
    FingerprintMismatch,
}

impl<Response> ExecutionOutcome<Response> {
    /// Applies a function to the outcome's response, if it has one.
    pub fn map<T>(self, f: impl FnOnce(Response) -> T) -> ExecutionOutcome<T> {
        match self {
            Self::Executed(response) => ExecutionOutcome::Executed(f(response)),
            Self::Replayed(response) => ExecutionOutcome::Replayed(f(response)),
            Self::Fenced {
                rejection,
                response,
                replay,
            } => ExecutionOutcome::Fenced {
                rejection,
                response: f(response),
                replay,
            },
            Self::InFlight => ExecutionOutcome::InFlight,
            Self::FingerprintMismatch => ExecutionOutcome::FingerprintMismatch,
        }
    }
}

/// Error when executing or replaying the operation.
#[derive(Debug, thiserror::Error)]
pub enum ExecutionError<StoreError, SideEffectError> {
    /// The store failed after the side effect ran, and the response may not be cached.
    #[error("completion failed after the side effect ran")]
    Completion {
        /// The store error.
        #[source]
        source: StoreError,
        /// The response the side effect produced, in its cached form.
        response: CachedResponse,
    },
    /// A cached response is unreadable as the type the retry expects. The side effect did not run.
    #[error("cached response could not be decoded")]
    Decode(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The side effect ran, and its response is not cached.
    #[error("response could not be encoded after the side effect ran")]
    Encode(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The side effect returned an error.
    #[error("side effect failed")]
    SideEffect(#[source] SideEffectError),
    /// The store failed before the side effect ran.
    #[error("store operation failed")]
    Store(#[source] StoreError),
}

/// Maps the result of caching to an execution outcome.
fn cached_outcome<Response, StoreError, SideEffectError>(
    cached: Result<CacheOutcome, StoreError>,
    value: Response,
    encoded: CachedResponse,
) -> Result<ExecutionOutcome<Response>, ExecutionError<StoreError, SideEffectError>> {
    match cached {
        Ok(CacheOutcome::Cached) => Ok(ExecutionOutcome::Executed(value)),
        Ok(CacheOutcome::Uncached { rejection, replay }) => Ok(ExecutionOutcome::Fenced {
            rejection,
            response: value,
            replay,
        }),
        Err(source) => Err(ExecutionError::Completion {
            source,
            response: encoded,
        }),
    }
}

/// Decodes the key's existing entry into an execution outcome.
fn replayed<Response: Cacheable, StoreError, SideEffectError>(
    replay: ReplayOutcome,
) -> Result<ExecutionOutcome<Response>, ExecutionError<StoreError, SideEffectError>> {
    let outcome = match replay {
        ReplayOutcome::Replayed(cached) => ExecutionOutcome::Replayed(
            Response::from_response(cached)
                .map_err(|error| ExecutionError::Decode(error.into()))?,
        ),
        ReplayOutcome::InFlight => ExecutionOutcome::InFlight,
        ReplayOutcome::FingerprintMismatch => ExecutionOutcome::FingerprintMismatch,
    };
    Ok(outcome)
}

impl From<ReplayOutcome> for ExecutionOutcome {
    fn from(outcome: ReplayOutcome) -> Self {
        match outcome {
            ReplayOutcome::Replayed(response) => Self::Replayed(response),
            ReplayOutcome::InFlight => Self::InFlight,
            ReplayOutcome::FingerprintMismatch => Self::FingerprintMismatch,
        }
    }
}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use std::time::Duration;

    use super::ClaimOutcome;
    use super::ExecutionError;
    use super::ExecutionOutcome;
    use crate::CachedResponse;
    use crate::ClaimGuard;
    use crate::FencedOutcome;
    use crate::IdempotencyKey;
    use crate::IdempotencyStore;
    use crate::Metadata;
    use crate::ReplayOutcome;
    use crate::fencing_token::Rejection;
    use crate::store::memory::MemoryStore;

    const OPERATION: &str = "POST /charges";
    const PROCESSING_TTL: Duration = Duration::from_secs(30);
    const COMPLETED_TTL: Duration = Duration::from_secs(60);

    fn memory_store() -> MemoryStore {
        MemoryStore::builder()
            .buffer(16)
            .sweep_interval(Duration::from_secs(60))
            .try_build()
            .expect("build memory store")
    }

    #[derive(Debug, thiserror::Error)]
    #[error("{0}")]
    struct Failed(&'static str);

    fn created(body: &'static [u8]) -> CachedResponse {
        CachedResponse {
            status_code: 201,
            metadata: Metadata::new(),
            body: body.into(),
        }
    }

    fn ran(body: &'static [u8]) -> Result<CachedResponse, Failed> {
        Ok(created(body))
    }

    #[tokio::test]
    async fn execute_or_replay_reports_fenced_after_lease_expiry() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("expired").expect("valid key");

        let first = store
            .claim(&key, Duration::ZERO)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move { ran(b"first") })
            .await
            .expect("execute");
        let ExecutionOutcome::Fenced {
            rejection,
            response,
            ..
        } = first
        else {
            panic!("expected the completion after lease expiry to be fenced");
        };
        assert_eq!(rejection, Rejection::KeyExpired);
        assert_eq!(response, created(b"first"));

        let second: ExecutionOutcome = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move { ran(b"second") })
            .await
            .expect("execute again");
        let ExecutionOutcome::Executed(response) = second else {
            panic!("expected the retry to re-run the side effect");
        };
        assert_eq!(response, created(b"second"));
    }

    #[tokio::test]
    async fn execute_or_replay_reports_fenced_after_reclaim() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("reclaimed").expect("valid key");
        let mut reclaimed: Option<ClaimGuard<'_, MemoryStore>> = None;

        let first = store
            .claim(&key, Duration::ZERO)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| {
                let store = &store;
                let key = &key;
                let slot = &mut reclaimed;
                async move {
                    let outcome = store
                        .claim(key, PROCESSING_TTL)
                        .fingerprint(OPERATION, b"{}")
                        .try_insert()
                        .await
                        .expect("claim");
                    let ClaimOutcome::Claimed(guard) = outcome else {
                        return Err(Failed("expected the expired key to be reclaimed"));
                    };
                    *slot = Some(guard);
                    ran(b"first")
                }
            })
            .await
            .expect("execute");
        let ExecutionOutcome::Fenced {
            rejection,
            response,
            ..
        } = first
        else {
            panic!("expected the completion after a reclaim to be fenced");
        };
        assert_eq!(rejection, Rejection::FencingMismatch);
        assert_eq!(response, created(b"first"));

        let guard = reclaimed
            .take()
            .expect("the reclaiming attempt holds the key");
        let applied = guard
            .complete(created(b"second"), COMPLETED_TTL)
            .await
            .expect("complete");
        assert_eq!(applied, FencedOutcome::Applied);

        let third: ExecutionOutcome = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                Err(Failed("the side effect must not re-run on a replay"))
            })
            .await
            .expect("replay");
        let ExecutionOutcome::Replayed(cached) = third else {
            panic!("expected the winner's response to replay");
        };
        assert_eq!(cached, created(b"second"));
        assert_ne!(cached, created(b"first"));
    }

    #[tokio::test]
    async fn execute_or_replay_reports_winner_response_when_fenced() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("overtaken").expect("valid key");

        let late = store
            .claim(&key, Duration::ZERO)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| {
                let store = &store;
                let key = &key;
                async move {
                    let winner: ExecutionOutcome = store
                        .claim(key, PROCESSING_TTL)
                        .fingerprint(OPERATION, b"{}")
                        .execute_or_replay(COMPLETED_TTL, |_token| async move { ran(b"winner") })
                        .await
                        .expect("execute");
                    assert!(matches!(winner, ExecutionOutcome::Executed(_)));
                    ran(b"late")
                }
            })
            .await
            .expect("execute");

        let ExecutionOutcome::Fenced { replay, .. } = late else {
            panic!("expected the late completion to be fenced");
        };
        assert_eq!(replay, Some(ReplayOutcome::Replayed(created(b"winner"))));
    }

    #[tokio::test(start_paused = true)]
    async fn guard_run_renews_lease() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("driven").expect("valid key");
        let outcome = store
            .claim(&key, Duration::from_secs(1))
            .keep_alive(Duration::from_secs(60))
            .fingerprint(OPERATION, b"{}")
            .try_insert()
            .await
            .expect("claim");
        let ClaimOutcome::Claimed(guard) = outcome else {
            panic!("expected a fresh claim");
        };

        guard.run(tokio::time::sleep(Duration::from_secs(5))).await;

        let cached = guard
            .complete(created(b"slow"), COMPLETED_TTL)
            .await
            .expect("complete");
        assert_eq!(cached, FencedOutcome::Applied);
    }

    #[tokio::test]
    async fn execute_or_replay_reports_in_flight() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("in-flight").expect("valid key");
        let held = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .try_insert()
            .await
            .expect("claim");
        let ClaimOutcome::Claimed(_guard) = held else {
            panic!("expected a fresh claim");
        };

        let outcome: ExecutionOutcome = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                Err(Failed("the side effect must not run while the key is held"))
            })
            .await
            .expect("execute");
        assert!(matches!(outcome, ExecutionOutcome::InFlight));
    }

    #[tokio::test]
    async fn execute_or_replay_rejects_foreign_body() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("reused").expect("valid key");

        let first = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{\"amount\": 1}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move { ran(b"first") })
            .await
            .expect("execute");
        assert!(matches!(first, ExecutionOutcome::Executed(_)));

        let second: ExecutionOutcome = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{\"amount\": 2}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                Err(Failed(
                    "the side effect must not run for a different request",
                ))
            })
            .await
            .expect("execute");
        assert!(matches!(second, ExecutionOutcome::FingerprintMismatch));
    }

    #[tokio::test]
    async fn owned_builder_executes_then_replays() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("owned").expect("valid key");

        let first = store
            .claim_owned(key.clone(), PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move { ran(b"first") })
            .await
            .expect("execute");
        assert!(matches!(first, ExecutionOutcome::Executed(_)));

        let second: ExecutionOutcome = store
            .claim_owned(key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                Err(Failed("the side effect must not re-run on a replay"))
            })
            .await
            .expect("replay");
        let ExecutionOutcome::Replayed(cached) = second else {
            panic!("expected the cached response to replay");
        };
        assert_eq!(cached, created(b"first"));
    }

    #[tokio::test]
    async fn owned_side_effect_error_leaves_the_claim() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("failed").expect("valid key");

        let failed = store
            .claim_owned(key.clone(), PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                Err::<CachedResponse, _>(Failed("boom"))
            })
            .await;
        assert!(matches!(failed, Err(ExecutionError::SideEffect(_))));

        let held = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .try_insert()
            .await
            .expect("claim");
        assert!(matches!(held, ClaimOutcome::Exists { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_owned_execution_keeps_claim() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("cancelled").expect("valid key");

        let execution = store
            .claim_owned(key.clone(), PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                tokio::time::sleep(PROCESSING_TTL).await;
                ran(b"cancelled")
            });
        tokio::time::timeout(Duration::from_secs(1), execution)
            .await
            .expect_err("the side effect outlasts the timeout");
        // Lets any spawned task run before the key is read.
        tokio::time::sleep(Duration::from_secs(1)).await;

        let held = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .try_insert()
            .await
            .expect("claim");
        assert!(matches!(held, ClaimOutcome::Exists { .. }));
    }

    #[tokio::test]
    async fn owned_futures_are_send_and_static() {
        fn assert_send_static<T: Send + 'static>(_: T) {}
        let store = memory_store();
        let key = IdempotencyKey::try_new("moved").expect("valid key");
        assert_send_static(
            store
                .claim_owned(key.clone(), PROCESSING_TTL)
                .fingerprint(OPERATION, b"{}")
                .try_insert(),
        );
        assert_send_static(
            store
                .claim_owned(key, PROCESSING_TTL)
                .fingerprint(OPERATION, b"{}")
                .execute_or_replay(COMPLETED_TTL, |_token| async move { ran(b"moved") }),
        );
    }

    #[tokio::test]
    async fn completion_failure_returns_the_response() {
        // The store's task lives on its own runtime, which the side effect shuts down, so the
        // completion finds the task gone.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        let store = MemoryStore::builder()
            .runtime(runtime.handle().clone())
            .try_build()
            .expect("build memory store");
        let key = IdempotencyKey::try_new("lost-store").expect("valid key");

        let failed = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| {
                let store = &store;
                async move {
                    runtime.shutdown_background();
                    while store.is_healthy() {
                        tokio::task::yield_now().await;
                    }
                    ran(b"lost")
                }
            })
            .await;

        let Err(ExecutionError::Completion { response, .. }) = failed else {
            panic!("expected the completion to fail");
        };
        assert_eq!(response, created(b"lost"));
    }

    #[tokio::test(start_paused = true)]
    async fn execute_or_replay_renews_the_lease_while_the_side_effect_runs() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("slow").expect("valid key");

        let first = store
            .claim(&key, Duration::from_secs(1))
            .keep_alive(Duration::from_secs(60))
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                ran(b"slow")
            })
            .await
            .expect("execute");
        assert!(matches!(first, ExecutionOutcome::Executed(_)));

        let second: ExecutionOutcome = store
            .claim(&key, Duration::from_secs(1))
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async move {
                Err(Failed("the side effect must not re-run on a replay"))
            })
            .await
            .expect("replay");
        assert!(matches!(second, ExecutionOutcome::Replayed(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn renewal_stops_at_the_ceiling() {
        let store = memory_store();
        let key = IdempotencyKey::try_new("too-slow").expect("valid key");

        let mut reclaimed: Option<ClaimGuard<'_, MemoryStore>> = None;

        let outcome: ExecutionOutcome = store
            .claim(&key, Duration::from_secs(1))
            .keep_alive(Duration::from_secs(2))
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| {
                let store = &store;
                let key = &key;
                let slot = &mut reclaimed;
                let claim = || {
                    store
                        .claim(key, PROCESSING_TTL)
                        .fingerprint(OPERATION, b"{}")
                        .try_insert()
                };
                async move {
                    // The renewal holds the key past its one second lease, until the ceiling.
                    tokio::time::sleep(Duration::from_millis(1_200)).await;
                    assert!(matches!(
                        claim().await.expect("claim"),
                        ClaimOutcome::Exists { .. }
                    ));

                    // Past the ceiling the lease lapses, so the next attempt takes the key.
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    let ClaimOutcome::Claimed(guard) = claim().await.expect("claim") else {
                        return Err(Failed("expected the lapsed key to be free"));
                    };
                    *slot = Some(guard);
                    ran(b"late")
                }
            })
            .await
            .expect("execute");

        let ExecutionOutcome::Fenced {
            rejection,
            response,
            ..
        } = outcome
        else {
            panic!("expected the completion after the ceiling to be fenced");
        };
        assert_eq!(rejection, Rejection::FencingMismatch);
        assert_eq!(response, created(b"late"));
    }
}

#[cfg(all(test, feature = "memory", feature = "json"))]
mod json_tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use serde::Deserialize;
    use serde::Serialize;

    use super::ClaimOutcome;
    use super::ExecutionError;
    use super::ExecutionOutcome;
    use crate::CachedResponse;
    use crate::IdempotencyKey;
    use crate::IdempotencyStore;
    use crate::Metadata;
    use crate::fencing_token::Rejection;
    use crate::store::memory::MemoryStore;

    const OPERATION: &str = "POST /credentials/issue";
    const PROCESSING_TTL: Duration = Duration::from_secs(30);
    const COMPLETED_TTL: Duration = Duration::from_secs(60);

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Issued {
        credential: String,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("signer down")]
    struct SignerDown;

    fn store() -> MemoryStore {
        MemoryStore::builder().try_build().expect("memory store")
    }

    fn signed(value: Issued) -> Result<Issued, SignerDown> {
        Ok(value)
    }

    fn issued() -> Issued {
        Issued {
            credential: "signed".to_owned(),
        }
    }

    #[tokio::test]
    async fn json_returns_the_value_then_replays_it() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");
        let runs = AtomicUsize::new(0);

        let first = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async {
                runs.fetch_add(1, Ordering::SeqCst);
                signed(issued())
            })
            .await
            .expect("first run");
        let second: ExecutionOutcome<Issued> = store
            .claim_owned(key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async {
                runs.fetch_add(1, Ordering::SeqCst);
                Err(SignerDown)
            })
            .await
            .expect("replay");

        let ExecutionOutcome::Executed(value) = first else {
            panic!("expected the first run to execute");
        };
        assert_eq!(value, issued());
        let ExecutionOutcome::Replayed(value) = second else {
            panic!("expected the retry to replay");
        };
        assert_eq!(value, issued());
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn json_reports_in_flight_and_reuse() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");
        let held = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .try_insert()
            .await
            .expect("claim");
        let ClaimOutcome::Claimed(_guard) = held else {
            panic!("expected a fresh claim");
        };

        let in_flight = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async { signed(issued()) })
            .await
            .expect("execute");
        let reused = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{\"other\": true}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async { signed(issued()) })
            .await
            .expect("execute");

        assert!(matches!(in_flight, ExecutionOutcome::InFlight));
        assert!(matches!(reused, ExecutionOutcome::FingerprintMismatch));
    }

    #[tokio::test]
    async fn owned_json_leaves_the_claim_when_the_side_effect_fails() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");

        let failed: Result<ExecutionOutcome<Issued>, _> = store
            .claim_owned(key.clone(), PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async { Err(SignerDown) })
            .await;
        let held = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .try_insert()
            .await
            .expect("claim");

        assert!(matches!(
            failed,
            Err(ExecutionError::SideEffect(SignerDown))
        ));
        assert!(matches!(held, ClaimOutcome::Exists { .. }));
    }

    #[tokio::test]
    async fn json_reports_undecodable_cached_response() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");
        let plain: Result<CachedResponse, SignerDown> =
            Ok(CachedResponse::new(200, Metadata::new(), "not json".into()));
        let cached = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .execute_or_replay(COMPLETED_TTL, |_token| async { plain })
            .await
            .expect("execute");

        let replay: Result<ExecutionOutcome<Issued>, _> = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async { Err(SignerDown) })
            .await;

        assert!(matches!(cached, ExecutionOutcome::Executed(_)));
        assert!(matches!(replay, Err(ExecutionError::Decode(_))));
    }

    #[tokio::test]
    async fn json_reports_fenced_when_another_attempt_completed_the_key() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");
        let late = Issued {
            credential: "late".to_owned(),
        };

        let lapsed = store
            .claim(&key, Duration::ZERO)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| {
                let store = &store;
                let key = &key;
                let late = late.clone();
                async move {
                    let winner = store
                        .claim(key, PROCESSING_TTL)
                        .fingerprint(OPERATION, b"{}")
                        .json()
                        .execute_or_replay(COMPLETED_TTL, |_token| async { signed(issued()) })
                        .await
                        .expect("execute");
                    assert!(matches!(winner, ExecutionOutcome::Executed(_)));
                    signed(late)
                }
            })
            .await
            .expect("execute");
        let replay: ExecutionOutcome<Issued> = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async { Err(SignerDown) })
            .await
            .expect("replay");

        let ExecutionOutcome::Fenced {
            rejection,
            response,
            ..
        } = lapsed
        else {
            panic!("expected the completion of a key another attempt completed to be fenced");
        };
        assert_eq!(rejection, Rejection::FencingMismatch);
        assert_eq!(response, late);
        let ExecutionOutcome::Replayed(value) = replay else {
            panic!("expected the winner's value to replay");
        };
        assert_eq!(value, issued());
    }

    #[tokio::test]
    async fn json_reports_fenced_when_another_attempt_holds_the_key() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");

        let lapsed = store
            .claim(&key, Duration::ZERO)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async {
                let held = store
                    .claim(&key, PROCESSING_TTL)
                    .fingerprint(OPERATION, b"{}")
                    .try_insert()
                    .await
                    .expect("claim");
                assert!(matches!(held, ClaimOutcome::Claimed(_)));
                signed(issued())
            })
            .await
            .expect("execute");

        let ExecutionOutcome::Fenced { rejection, .. } = lapsed else {
            panic!("expected the completion of a key another attempt holds to be fenced");
        };
        assert_eq!(rejection, Rejection::FencingMismatch);
    }

    #[tokio::test]
    async fn owned_json_reports_fenced_when_another_attempt_holds_the_key() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");

        let lapsed = store
            .claim_owned(key.clone(), Duration::ZERO)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| {
                let store = store.clone();
                let key = key.clone();
                async move {
                    let held = store
                        .claim(&key, PROCESSING_TTL)
                        .fingerprint(OPERATION, b"{}")
                        .try_insert()
                        .await
                        .expect("claim");
                    assert!(matches!(held, ClaimOutcome::Claimed(_)));
                    signed(issued())
                }
            })
            .await
            .expect("execute");

        let ExecutionOutcome::Fenced { rejection, .. } = lapsed else {
            panic!("expected the completion of a key another attempt holds to be fenced");
        };
        assert_eq!(rejection, Rejection::FencingMismatch);
    }

    #[tokio::test(start_paused = true)]
    async fn json_caches_the_value_after_its_claim_lapsed() {
        let store = store();
        let key = IdempotencyKey::try_new("offer-8f21").expect("valid key");
        let runs = AtomicUsize::new(0);

        // The lease lapses while the side effect runs, and no other attempt takes the key.
        let lapsed = store
            .claim(&key, Duration::from_secs(1))
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async {
                runs.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(5)).await;
                signed(issued())
            })
            .await
            .expect("execute");
        let retry: ExecutionOutcome<Issued> = store
            .claim(&key, PROCESSING_TTL)
            .fingerprint(OPERATION, b"{}")
            .json()
            .execute_or_replay(COMPLETED_TTL, |_token| async {
                runs.fetch_add(1, Ordering::SeqCst);
                Err(SignerDown)
            })
            .await
            .expect("replay");

        assert!(matches!(lapsed, ExecutionOutcome::Executed(_)));
        let ExecutionOutcome::Replayed(value) = retry else {
            panic!("expected the retry to replay");
        };
        assert_eq!(value, issued());
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }
}
