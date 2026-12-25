//! Borrowed and owned claim guards.
use std::fmt;
use std::time::Duration;

use crate::CachedResponse;
use crate::FencedOutcome;
use crate::IdempotencyEntry;
use crate::IdempotencyKey;
use crate::IdempotencyStore;
use crate::InsertResult;
use crate::ReplayOutcome;
use crate::entry::Processing;
use crate::fencing_token::FencingToken;
use crate::fencing_token::Rejection;

/// A borrowed handle to a claimed key.
///
/// Dropping it leaves the claim in place until its lease expires.
#[must_use = "a dropped guard leaves the key claimed until its lease ends"]
pub struct ClaimGuard<'a, S: IdempotencyStore> {
    store: &'a S,
    key: &'a IdempotencyKey,
    fencing_token: FencingToken,
    entry: IdempotencyEntry<Processing>,
    keep_alive: Option<Duration>,
}

impl<S: IdempotencyStore> fmt::Debug for ClaimGuard<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimGuard")
            .field("key", &self.key)
            .field("fencing_token", &self.fencing_token)
            .finish_non_exhaustive()
    }
}

impl<'a, S: IdempotencyStore> ClaimGuard<'a, S> {
    /// Creates a borrowed claim guard owning the claimed entry.
    pub(crate) const fn new(
        store: &'a S,
        key: &'a IdempotencyKey,
        fencing_token: FencingToken,
        entry: IdempotencyEntry<Processing>,
        keep_alive: Option<Duration>,
    ) -> Self {
        Self {
            store,
            key,
            fencing_token,
            entry,
            keep_alive,
        }
    }
}

impl<S: IdempotencyStore> ClaimGuard<'_, S> {
    /// Borrows this guard's claim.
    const fn claim(&self) -> Claim<'_, S> {
        Claim {
            store: self.store,
            key: self.key,
            entry: &self.entry,
            fencing_token: self.fencing_token,
        }
    }

    /// Returns the fencing token issued for this claim.
    pub const fn fencing_token(&self) -> FencingToken {
        self.fencing_token
    }

    /// Extends the claim's lease by the given TTL while the side effect runs.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn touch(&self, ttl: Duration) -> Result<FencedOutcome, S::Error> {
        self.claim().touch(ttl).await
    }

    /// Consumes the guard and caches the response as the completed result for the given TTL.
    ///
    /// The completed entry inherits the claim's fingerprint, and the cached response is bound
    /// to the request that was claimed.
    ///
    /// The returned [`FencedOutcome`] reports whether the write applied or was rejected by the
    /// fencing token.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn complete(
        self,
        response: CachedResponse,
        completed_ttl: Duration,
    ) -> Result<FencedOutcome, S::Error> {
        self.claim().complete(response, completed_ttl).await
    }

    /// Consumes the guard and frees the key, and a retry can run the side effect at once.
    ///
    /// Use it only when the side effect did not run.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn release(self) -> Result<FencedOutcome, S::Error> {
        self.claim().release().await
    }

    /// Runs the work, renewing the lease up to the ceiling set with
    /// [`keep_alive`](crate::ClaimBuilder::keep_alive) on the builder.
    ///
    /// Without a ceiling the lease is not renewed. A failed renewal is logged and tried again
    /// before the lease ends. Work that blocks its thread also blocks the renewal.
    pub async fn run<T>(&self, work: impl Future<Output = T>) -> T {
        self.claim().run(self.keep_alive, work).await
    }

    /// Consumes the guard and caches the response, claiming the key again if this claim was lost.
    ///
    /// If the key is free, the response is cached with the new claim. If another attempt has
    /// taken it, that attempt keeps it, and the outcome reports what a retry gets. A completion
    /// that fails with a store error is tried once more.
    ///
    /// # Errors
    ///
    /// Returns an error if a store operation fails.
    pub async fn complete_or_reclaim(
        self,
        response: CachedResponse,
        completed_ttl: Duration,
    ) -> Result<CacheOutcome, S::Error> {
        self.cache(&response, completed_ttl).await
    }

    /// Caches a borrowed response as [`complete_or_reclaim`](Self::complete_or_reclaim) does.
    pub(crate) async fn cache(
        &self,
        response: &CachedResponse,
        completed_ttl: Duration,
    ) -> Result<CacheOutcome, S::Error> {
        self.claim().cache(response, completed_ttl).await
    }
}

/// An owned claim handle that can outlive the current stack frame.
///
/// Dropping it leaves the claim in place until its lease expires.
#[must_use = "a dropped guard leaves the key claimed until its lease ends"]
pub struct OwnedClaimGuard<S: IdempotencyStore> {
    store: S,
    key: IdempotencyKey,
    fencing_token: FencingToken,
    entry: IdempotencyEntry<Processing>,
    keep_alive: Option<Duration>,
}

impl<S: IdempotencyStore> fmt::Debug for OwnedClaimGuard<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedClaimGuard")
            .field("key", &self.key)
            .field("fencing_token", &self.fencing_token)
            .finish_non_exhaustive()
    }
}

impl<S: IdempotencyStore> OwnedClaimGuard<S> {
    /// Creates an owned claim guard.
    pub(crate) const fn new(
        store: S,
        key: IdempotencyKey,
        fencing_token: FencingToken,
        entry: IdempotencyEntry<Processing>,
        keep_alive: Option<Duration>,
    ) -> Self {
        Self {
            store,
            key,
            fencing_token,
            entry,
            keep_alive,
        }
    }

    /// Returns the fencing token issued for this claim.
    pub const fn fencing_token(&self) -> FencingToken {
        self.fencing_token
    }

    /// Borrows this guard's claim.
    const fn claim(&self) -> Claim<'_, S> {
        Claim {
            store: &self.store,
            key: &self.key,
            entry: &self.entry,
            fencing_token: self.fencing_token,
        }
    }

    /// Extends the claim's lease by the given TTL while the side effect runs.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn touch(&self, ttl: Duration) -> Result<FencedOutcome, S::Error> {
        self.claim().touch(ttl).await
    }

    /// Consumes the guard and caches the response as the completed result for the given TTL.
    ///
    /// The completed entry inherits the claim's fingerprint, and the cached response is bound
    /// to the request that was claimed. The returned [`FencedOutcome`] reports whether the
    /// write applied or was rejected by the fencing token.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn complete(
        self,
        response: CachedResponse,
        completed_ttl: Duration,
    ) -> Result<FencedOutcome, S::Error> {
        self.claim().complete(response, completed_ttl).await
    }

    /// Consumes the guard and frees the key, and a retry can run the side effect at once.
    ///
    /// Use it only when the side effect did not run.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    pub async fn release(self) -> Result<FencedOutcome, S::Error> {
        self.claim().release().await
    }

    /// Runs the work, renewing the lease up to the ceiling set with
    /// [`keep_alive`](crate::OwnedClaimBuilder::keep_alive) on the builder.
    ///
    /// Without a ceiling the lease is not renewed. A failed renewal is logged and tried again
    /// before the lease ends. Work that blocks its thread also blocks the renewal.
    pub async fn run<T>(&self, work: impl Future<Output = T>) -> T {
        self.claim().run(self.keep_alive, work).await
    }

    /// Consumes the guard and caches the response, claiming the key again if this claim was lost.
    ///
    /// If the key is free, the response is cached with the new claim. If another attempt has
    /// taken it, that attempt keeps it, and the outcome reports what a retry gets. A completion
    /// that fails with a store error is tried once more.
    ///
    /// # Errors
    ///
    /// Returns an error if a store operation fails.
    pub async fn complete_or_reclaim(
        self,
        response: CachedResponse,
        completed_ttl: Duration,
    ) -> Result<CacheOutcome, S::Error> {
        self.claim().cache(&response, completed_ttl).await
    }
}

/// The outcome of caching a response with a claim.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "an uncached response is lost to a retry"]
pub enum CacheOutcome {
    /// The response is cached for the key.
    Cached,
    /// The response is not cached, and the store's rejection says why.
    Uncached {
        /// The reason the store rejected the completion.
        rejection: Rejection,
        /// The outcome a retry gets, when another attempt owns the key.
        replay: Option<ReplayOutcome>,
    },
}

/// A guard's claim, with the store and the key it acts on.
struct Claim<'a, S> {
    store: &'a S,
    key: &'a IdempotencyKey,
    entry: &'a IdempotencyEntry<Processing>,
    fencing_token: FencingToken,
}

impl<S> Clone for Claim<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Claim<'_, S> {}

impl<S: IdempotencyStore> Claim<'_, S> {
    /// Extends the lease by the given TTL.
    async fn touch(self, ttl: Duration) -> Result<FencedOutcome, S::Error> {
        self.store.touch(self.key, self.fencing_token, ttl).await
    }

    /// Caches the response as the completed result for the given TTL.
    async fn complete(
        self,
        response: CachedResponse,
        completed_ttl: Duration,
    ) -> Result<FencedOutcome, S::Error> {
        let entry = self.entry.complete(response, completed_ttl);
        self.store
            .complete(self.key, entry, self.fencing_token)
            .await
    }

    /// Frees the key.
    async fn release(self) -> Result<FencedOutcome, S::Error> {
        self.store.remove(self.key, self.fencing_token).await
    }

    /// Runs the work, renewing the lease up to the ceiling when there is one.
    async fn run<T>(self, ceiling: Option<Duration>, work: impl Future<Output = T>) -> T {
        let Some(ceiling) = ceiling else {
            return work.await;
        };
        tokio::select! {
            output = work => output,
            never = renew(
                |ttl| self.touch(ttl), self.key, self.entry.ttl, ceiling
            ) => match never {},
        }
    }

    /// Caches the response, and claims the key again if the store rejects the write.
    ///
    /// A rejection means this claim was lost while the side effect ran. Claiming the key again
    /// shows its current entry. If the key is free, the response is cached with the new claim. If
    /// another attempt has taken it, that attempt keeps it, and the outcome reports what a
    /// retry gets.
    ///
    /// A completion that fails with a store error is tried once more.
    async fn cache(
        self,
        response: &CachedResponse,
        completed_ttl: Duration,
    ) -> Result<CacheOutcome, S::Error> {
        let completion = match self.complete(response.clone(), completed_ttl).await {
            Ok(completion) => completion,
            // The write may have applied with its reply lost, and the second try reports which.
            Err(_error) => {
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    key = %self.key.digest(),
                    error = %_error,
                    "the completion failed, trying again"
                );
                self.complete(response.clone(), completed_ttl).await?
            }
        };
        let rejection = match completion {
            FencedOutcome::Applied | FencedOutcome::Rejected(Rejection::AlreadyCompleted) => {
                return Ok(CacheOutcome::Cached);
            }
            FencedOutcome::Rejected(rejection) => rejection,
        };
        #[cfg(feature = "tracing")]
        tracing::warn!(
            key = %self.key.digest(),
            ?rejection,
            "the store rejected the completion after the side effect ran, claiming the key again"
        );

        match self.store.try_insert(self.key, *self.entry).await? {
            InsertResult::Claimed { fencing_token } => {
                let claimed = Self {
                    fencing_token,
                    ..self
                };
                match claimed.complete(response.clone(), completed_ttl).await? {
                    FencedOutcome::Applied => Ok(CacheOutcome::Cached),
                    FencedOutcome::Rejected(rejection) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            key = %self.key.digest(),
                            ?rejection,
                            "the new claim was lost before the response was cached"
                        );
                        Ok(CacheOutcome::Uncached {
                            rejection,
                            replay: None,
                        })
                    }
                }
            }
            InsertResult::Exists(existing) => Ok(CacheOutcome::Uncached {
                rejection,
                replay: Some(existing.replay(self.entry.fingerprint)),
            }),
        }
    }
}

/// Renews the lease every half lease until the ceiling or a lost lease, then waits forever.
///
/// A renewal that fails or takes too long is tried again after a quarter of that interval.
async fn renew<F, Fut, E>(
    mut touch: F,
    key: &IdempotencyKey,
    lease: Duration,
    ceiling: Duration,
) -> !
where
    F: FnMut(Duration) -> Fut,
    Fut: Future<Output = Result<FencedOutcome, E>>,
    E: std::fmt::Display,
{
    #[cfg(not(feature = "tracing"))]
    let _ = key;
    let interval = lease / 2;
    if !interval.is_zero() {
        let retry = interval / 4;
        let renewals = async {
            let mut delay = interval;
            loop {
                tokio::time::sleep(delay).await;
                delay = match tokio::time::timeout(retry, touch(lease)).await {
                    Ok(Ok(FencedOutcome::Applied)) => interval,
                    Ok(Ok(FencedOutcome::Rejected(_lost))) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            key = %key.digest(),
                            rejection = ?_lost,
                            "the processing lease was lost"
                        );
                        return;
                    }
                    Ok(Err(_error)) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            key = %key.digest(),
                            error = %_error,
                            "failed to renew the processing lease"
                        );
                        retry
                    }
                    Err(_elapsed) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            key = %key.digest(),
                            "renewing the processing lease timed out"
                        );
                        retry
                    }
                };
            }
        };
        if tokio::time::timeout(ceiling, renewals).await.is_err() {
            #[cfg(feature = "tracing")]
            tracing::warn!(key = %key.digest(), "keep-alive ceiling reached, the lease will lapse");
        }
    }
    std::future::pending().await
}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::renew;
    use crate::FencedOutcome;
    use crate::IdempotencyKey;
    use crate::IdempotencyStore;
    use crate::claim::OwnedClaimOutcome;
    use crate::store::memory::MemoryStore;

    const TTL: Duration = Duration::from_secs(60);

    #[tokio::test]
    async fn released_guard_frees_key() {
        let store = MemoryStore::builder()
            .try_build()
            .expect("build memory store");
        let key = IdempotencyKey::try_new("released").expect("valid key");
        let claim = || {
            store
                .claim_owned(key.clone(), TTL)
                .fingerprint("POST /charges", b"{}")
                .try_insert()
        };

        let OwnedClaimOutcome::Claimed(guard) = claim().await.expect("claim") else {
            panic!("expected a fresh claim");
        };
        let _ = guard.release().await.expect("release");

        let retry = claim().await.expect("claim again");
        assert!(matches!(retry, OwnedClaimOutcome::Claimed(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn failed_renewal_is_retried_before_lease_ends() {
        let key = IdempotencyKey::try_new("flaky").expect("valid key");
        let start = Instant::now();
        let mut touches = Vec::new();

        let renewal = renew(
            |_ttl| {
                touches.push(start.elapsed());
                let failed = touches.len() == 1;
                async move {
                    if failed {
                        Err("the store is down")
                    } else {
                        Ok(FencedOutcome::Applied)
                    }
                }
            },
            &key,
            TTL,
            TTL,
        );
        tokio::time::timeout(TTL, renewal)
            .await
            .expect_err("a renewal never returns");

        assert!(touches.get(1).is_some_and(|retried| *retried < TTL));
    }
}
