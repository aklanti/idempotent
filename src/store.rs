//! Idempotency store trait and result types.

use std::time::Duration;

use crate::FencedOutcome;
use crate::entry::Completed;
use crate::entry::ExistingEntry;
use crate::entry::IdempotencyEntry;
use crate::entry::Processing;
use crate::fencing_token::FencingToken;
use crate::key::IdempotencyKey;
#[cfg(all(test, any(feature = "memory", feature = "valkey")))]
mod contract;
#[cfg(feature = "memory")]
pub mod memory;
#[cfg(feature = "valkey")]
pub mod valkey;

use crate::claim::ClaimBuilder;
use crate::claim::NoFingerprint;
use crate::claim::OwnedClaimBuilder;

/// Trait for idempotency entry storage backends.
pub trait IdempotencyStore: Send + Sync + 'static {
    /// The error type returned by store operations.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Attempts to claim an idempotency key.
    ///
    /// Returns [`InsertResult::Claimed`] when the key was free, or [`InsertResult::Exists`]
    /// with the existing entry when it was already taken.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    fn try_insert(
        &self,
        key: &IdempotencyKey,
        entry: IdempotencyEntry<Processing>,
    ) -> impl Future<Output = Result<InsertResult, Self::Error>> + Send;

    /// Creates a builder for a borrowed claim.
    ///
    /// The processing TTL must be much longer than a store round trip. With a zero TTL, two
    /// requests with one key both run the side effect.
    fn claim<'store>(
        &'store self,
        key: &'store IdempotencyKey,
        processing_ttl: Duration,
    ) -> ClaimBuilder<'store, Self, NoFingerprint>
    where
        Self: Sized,
    {
        ClaimBuilder::new(self, key, processing_ttl)
    }

    /// Creates a builder for an owned claim.
    ///
    /// The builder and the futures it returns own a clone of the store and the key, and
    /// can move across tasks and runtimes.
    ///
    /// The processing TTL must be much longer than a store round trip. With a zero TTL, two
    /// requests with one key both run the side effect.
    ///
    /// # Examples
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use idempotent::{IdempotencyKey, IdempotencyStore, OwnedClaimOutcome};
    /// # use idempotent::memory::MemoryStore;
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let store = MemoryStore::builder().try_build()?;
    /// let key = IdempotencyKey::try_new("offer-8f21")?;
    ///
    /// let outcome = store
    ///     .claim_owned(key, Duration::from_secs(30))
    ///     .fingerprint("POST /credentials/issue", b"{}")
    ///     .try_insert()
    ///     .await?;
    /// let OwnedClaimOutcome::Claimed(guard) = outcome else {
    ///     return Ok(());
    /// };
    /// // Nothing ran, and the key can be freed.
    /// guard.release().await?;
    /// # Ok(())
    /// # }
    /// ```
    fn claim_owned(
        &self,
        key: IdempotencyKey,
        processing_ttl: Duration,
    ) -> OwnedClaimBuilder<Self, NoFingerprint>
    where
        Self: Sized + Clone,
    {
        OwnedClaimBuilder::new(self.clone(), key, processing_ttl)
    }

    /// Marks a claimed key as completed and caches its response.
    ///
    /// The entry's `ttl` is the completed lease. The fencing token must match the one returned
    /// by [`Self::try_insert`].
    ///
    /// The returned [`FencedOutcome`] reports whether the write applied or was rejected, and
    /// every store reports it the same way. If another attempt replaced the token, the rejection
    /// is a fencing mismatch, whether that attempt is still running or has already finished. If
    /// this claim already completed, the rejection says so and the entry keeps the response it
    /// stored. If the key has no entry, it has expired. If the entry's fingerprint differs from
    /// the claimed one, the rejection is a fingerprint mismatch. A rejected completion writes
    /// nothing.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    fn complete(
        &self,
        key: &IdempotencyKey,
        entry: IdempotencyEntry<Completed>,
        fencing_token: FencingToken,
    ) -> impl Future<Output = Result<FencedOutcome, Self::Error>> + Send;

    /// Removes an idempotency entry if the fencing token still owns the claim.
    ///
    /// A matching token removes a live claim. A completed entry stays, and the rejection reports
    /// that the claim already completed; [`purge`](Self::purge) deletes one. A token another
    /// attempt replaced is a fencing mismatch, and a key with no entry has expired.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    fn remove(
        &self,
        key: &IdempotencyKey,
        fencing_token: FencingToken,
    ) -> impl Future<Output = Result<FencedOutcome, Self::Error>> + Send;

    /// Extends a key's processing lease by the given TTL while the fencing token matches the claim.
    ///
    /// It reports the same outcomes as [`complete`](Self::complete). If another attempt took the
    /// key, the outcome is a fencing mismatch. A claim that already completed is rejected as such.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    fn touch(
        &self,
        key: &IdempotencyKey,
        fencing_token: FencingToken,
        ttl: Duration,
    ) -> impl Future<Output = Result<FencedOutcome, Self::Error>> + Send;

    /// Removes a key unconditionally, bypassing the fencing-token check.
    ///
    /// # Errors
    ///
    /// Returns an error if the store operation fails.
    fn purge(&self, key: &IdempotencyKey) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// The result of [`IdempotencyStore::try_insert`].
#[derive(Debug, Clone)]
#[must_use = "a claimed key stays claimed until its lease ends"]
pub enum InsertResult {
    /// A key is successfully claimed.
    ///
    /// The key was absent or expired. The request owns the claim and should
    /// execute the handler.
    Claimed {
        /// A fencing token to prevent zombie completion.
        fencing_token: FencingToken,
    },
    /// The key already has an entry.
    Exists(ExistingEntry),
}
