//! In-memory idempotency store.

use std::fmt;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use super::IdempotencyStore;
use super::InsertResult;
use crate::FencedOutcome;
use crate::entry::Completed;
use crate::entry::IdempotencyEntry;
use crate::entry::Processing;
use crate::fencing_token::FencingToken;
use crate::key::IdempotencyKey;

mod actor;
mod command;
mod error;

use self::actor::MemoryStoreActor;
use self::command::Command;
#[doc(inline)]
pub use self::error::MemoryStoreError;

/// The longest sweep interval, thirty years. A longer one overflows the clock.
const MAX_SWEEP_INTERVAL: Duration = Duration::from_hours(30 * 365 * 24);

/// An in-memory [`IdempotencyStore`].
///
/// Entries are automatically swept at the configured interval.
#[derive(Clone)]
pub struct MemoryStore {
    tx: mpsc::Sender<Command>,
    stopped: watch::Receiver<()>,
}

impl MemoryStore {
    /// Returns `true` while the background task is alive and accepting commands.
    pub fn is_healthy(&self) -> bool {
        !self.tx.is_closed()
    }

    /// Stops the store and waits until its background task has ended.
    ///
    /// Queued commands still run. Every clone stops with the store, and a later call on one
    /// returns [`MemoryStoreError::TaskStopped`].
    pub async fn close(mut self) {
        let _ = self.tx.send(Command::Close).await;
        // The task sends no value, and the wait ends when it drops the sender.
        let _ = self.stopped.changed().await;
    }

    /// Sends a command and waits for its reply.
    async fn request<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<T, MemoryStoreError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(command(reply))
            .await
            .map_err(|_| MemoryStoreError::TaskStopped)?;
        rx.await.map_err(|_| MemoryStoreError::TaskStopped)
    }

    /// Starts building a store with default settings.
    pub const fn builder() -> MemoryStoreBuilder {
        MemoryStoreBuilder {
            buffer: 64,
            sweep_interval: Duration::from_mins(1),
            max_entries: 100_000,
            runtime: None,
        }
    }

    /// Returns the number of entries in memory.
    ///
    /// # Errors
    ///
    /// Returns an error if the background task has stopped.
    pub async fn len(&self) -> Result<usize, MemoryStoreError> {
        self.request(|reply| Command::Len { reply }).await
    }

    /// Returns `true` when the store has no entries.
    ///
    /// # Errors
    ///
    /// Returns an error if the background task has stopped.
    pub async fn is_empty(&self) -> Result<bool, MemoryStoreError> {
        self.len().await.map(|count| count == 0)
    }
}

impl fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryStore").finish_non_exhaustive()
    }
}

impl IdempotencyStore for MemoryStore {
    type Error = MemoryStoreError;

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            name = "MemoryStore::try_insert",
            level = tracing::Level::INFO,
            skip_all,
            fields(key = %key.digest()),
            err(Debug),
        )
    )]
    async fn try_insert(
        &self,
        key: &IdempotencyKey,
        entry: IdempotencyEntry<Processing>,
    ) -> Result<InsertResult, Self::Error> {
        self.request(|reply| Command::TryInsert {
            key: key.clone(),
            entry,
            reply,
        })
        .await?
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            name = "MemoryStore::complete",
            level = tracing::Level::INFO,
            skip_all,
            fields(key = %key.digest()),
            err(Debug),
        )
    )]
    async fn complete(
        &self,
        key: &IdempotencyKey,
        entry: IdempotencyEntry<Completed>,
        fencing_token: FencingToken,
    ) -> Result<FencedOutcome, Self::Error> {
        self.request(|reply| Command::Complete {
            key: key.clone(),
            entry,
            fencing_token,
            reply,
        })
        .await
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            name = "MemoryStore::remove",
            level = tracing::Level::INFO,
            skip_all,
            fields(key = %key.digest()),
            err(Debug),
        )
    )]
    async fn remove(
        &self,
        key: &IdempotencyKey,
        fencing_token: FencingToken,
    ) -> Result<FencedOutcome, Self::Error> {
        self.request(|reply| Command::Remove {
            key: key.clone(),
            fencing_token,
            reply,
        })
        .await
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            name = "MemoryStore::touch",
            level = tracing::Level::INFO,
            skip_all,
            fields(key = %key.digest()),
            err(Debug),
        )
    )]
    async fn touch(
        &self,
        key: &IdempotencyKey,
        fencing_token: FencingToken,
        ttl: Duration,
    ) -> Result<FencedOutcome, Self::Error> {
        self.request(|reply| Command::Touch {
            key: key.clone(),
            fencing_token,
            ttl,
            reply,
        })
        .await
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            name = "MemoryStore::purge",
            level = tracing::Level::INFO,
            skip_all,
            fields(key = %key.digest()),
            err(Debug),
        )
    )]
    async fn purge(&self, key: &IdempotencyKey) -> Result<(), Self::Error> {
        self.request(|reply| Command::Purge {
            key: key.clone(),
            reply,
        })
        .await
    }
}

/// Memory store builder.
#[derive(Debug)]
#[must_use = "a store builder does nothing until `try_build` runs"]
pub struct MemoryStoreBuilder {
    buffer: usize,
    sweep_interval: Duration,
    max_entries: usize,
    runtime: Option<Handle>,
}

impl MemoryStoreBuilder {
    /// Sets the command-channel capacity. The value must be greater than `0`.
    pub const fn buffer(mut self, buffer: usize) -> Self {
        self.buffer = buffer;
        self
    }

    /// Sets how often expired entries are swept.
    pub const fn sweep_interval(mut self, interval: Duration) -> Self {
        self.sweep_interval = interval;
        self
    }

    /// Caps the number of entries, one hundred thousand by default.
    ///
    /// A new key is rejected with [`MemoryStoreError::Full`] while the store is at the cap.
    /// Expired entries count until the next sweep. The cap does not bound the size of a
    /// response.
    pub const fn max_entries(mut self, max: usize) -> Self {
        self.max_entries = max;
        self
    }

    /// Sets the runtime the background task runs on, instead of the current one.
    pub fn runtime(mut self, handle: Handle) -> Self {
        self.runtime = Some(handle);
        self
    }

    /// Builds the store and spawns its background task.
    ///
    /// # Errors
    ///
    /// Returns an error if the buffer or sweep interval is zero, or if no runtime was set and
    /// none is currently running.
    pub fn try_build(self) -> Result<MemoryStore, MemoryStoreError> {
        if self.buffer == 0 {
            return Err(MemoryStoreError::ZeroBuffer);
        }
        if self.sweep_interval.is_zero() {
            return Err(MemoryStoreError::ZeroSweepInterval);
        }
        let handle = match self.runtime {
            Some(handle) => handle,
            None => Handle::try_current().map_err(|_| MemoryStoreError::NoRuntime)?,
        };
        let (tx, rx) = mpsc::channel(self.buffer.min(Semaphore::MAX_PERMITS));
        let (running, stopped) = watch::channel(());
        let sweep_interval = self.sweep_interval.min(MAX_SWEEP_INTERVAL);
        handle.spawn(MemoryStoreActor::default().run(
            rx,
            sweep_interval,
            self.max_entries,
            running,
        ));
        Ok(MemoryStore { tx, stopped })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use googletest::expect_that;
    use googletest::gtest;
    use googletest::matchers::anything;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::is_true;
    use googletest::matchers::ok;
    use googletest::matchers::pat;

    use super::*;
    use crate::Metadata;
    use crate::entry::CachedResponse;
    use crate::entry::ExistingEntry;
    use crate::fencing_token::Rejection;
    use crate::fingerprint::DefaultFingerprintStrategy;
    use crate::fingerprint::FingerprintStrategy;

    const fn assert_usable_with_middleware<S: IdempotencyStore + Clone + Send + Sync + 'static>() {}
    const _: () = assert_usable_with_middleware::<MemoryStore>();

    const TTL: Duration = Duration::from_secs(60);

    fn response(body: &'static [u8]) -> CachedResponse {
        CachedResponse {
            status_code: 200,
            metadata: Metadata::default(),
            body: Bytes::from_static(body),
        }
    }

    #[gtest]
    fn insert_existing_processing_returns_existing_processing() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("chimamanda").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let entry = IdempotencyEntry::new(fingerprint, TTL);

        let first = store.try_insert(key.clone(), entry);
        expect_that!(
            first,
            pat!(InsertResult::Claimed {
                fencing_token: anything()
            })
        );

        let second = store.try_insert(key, entry);
        expect_that!(second, pat!(InsertResult::Exists(_)));
    }
    #[gtest]
    fn insert_existing_completed_return_existing_completed() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("lumumba").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let entry = IdempotencyEntry::new(fingerprint, TTL);
        let response = CachedResponse {
            status_code: 200,
            metadata: Metadata::default(),
            body: vec![].into(),
        };

        let first = store.try_insert(key.clone(), entry);
        expect_that!(
            first,
            pat!(InsertResult::Claimed {
                fencing_token: anything()
            })
        );

        let InsertResult::Claimed { fencing_token } = first else {
            return;
        };

        let completed = entry.complete(response, TTL);
        let _ = store.complete(key.clone(), completed, fencing_token);

        let second = store.try_insert(
            key,
            IdempotencyEntry::new(DefaultFingerprintStrategy.compute("/submit", &[]), TTL),
        );
        expect_that!(
            second,
            pat!(InsertResult::Exists(pat!(ExistingEntry::Completed(
                anything()
            ))))
        );
    }
    #[gtest]
    fn insert_on_expired_key_claims_entry() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("lumumba").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let entry = IdempotencyEntry::new(fingerprint, Duration::ZERO);

        let first = store.try_insert(key.clone(), entry);
        expect_that!(
            first,
            pat!(InsertResult::Claimed {
                fencing_token: anything()
            })
        );

        std::thread::sleep(Duration::from_millis(1));

        let entry = IdempotencyEntry::new(fingerprint, Duration::ZERO);
        let second = store.try_insert(key, entry);
        expect_that!(
            second,
            pat!(InsertResult::Claimed {
                fencing_token: anything()
            })
        );
    }

    #[gtest]
    fn complete_with_mismatched_fencing_token_is_noop() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("lumumba").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let entry = IdempotencyEntry::new(fingerprint, TTL);
        let response = CachedResponse {
            status_code: 200,
            metadata: Metadata::default(),
            body: vec![].into(),
        };

        let first = store.try_insert(key.clone(), entry);
        expect_that!(
            first,
            pat!(InsertResult::Claimed {
                fencing_token: anything()
            })
        );

        let completed = entry.complete(response, TTL);
        let wrong_token = FencingToken::new(0, u64::MAX);
        let _ = store.complete(key.clone(), completed, wrong_token);

        let second = store.try_insert(key, IdempotencyEntry::new(fingerprint, TTL));
        expect_that!(
            second,
            pat!(InsertResult::Exists(pat!(ExistingEntry::Processing(
                anything()
            ))))
        );
    }

    #[gtest]
    fn remove_allows_reinsert() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("lumumba").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let entry = IdempotencyEntry::new(fingerprint, TTL);

        let first = store.try_insert(key.clone(), entry);
        expect_that!(
            first,
            pat!(InsertResult::Claimed {
                fencing_token: anything()
            })
        );

        let InsertResult::Claimed { fencing_token } = first else {
            panic!("expected fencing token");
        };

        let _ = store.remove(&key, fencing_token);

        let entry = IdempotencyEntry::new(fingerprint, TTL);
        let second = store.try_insert(key, entry);
        expect_that!(
            second,
            pat!(InsertResult::Claimed {
                fencing_token: anything()
            })
        );
    }

    #[gtest]
    fn remove_keeps_completed_entry() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("lumumba").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let InsertResult::Claimed { fencing_token } =
            store.try_insert(key.clone(), IdempotencyEntry::new(fingerprint, TTL))
        else {
            panic!("expected a fresh claim");
        };
        let completed = IdempotencyEntry::new(fingerprint, TTL).complete(response(b"kept"), TTL);
        let _ = store.complete(key.clone(), completed, fencing_token);

        let removed = store.remove(&key, fencing_token);

        expect_that!(
            removed,
            eq(FencedOutcome::Rejected(Rejection::AlreadyCompleted))
        );
        let replay = store.try_insert(key, IdempotencyEntry::new(fingerprint, TTL));
        expect_that!(
            replay,
            pat!(InsertResult::Exists(pat!(ExistingEntry::Completed(
                anything()
            ))))
        );
    }

    #[gtest]
    #[tokio::test]
    async fn unreceived_claim_frees_key() {
        let store = MemoryStore::builder().try_build().expect("build");
        let key = IdempotencyKey::try_new("lumumba").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let (reply, receiver) = oneshot::channel();
        drop(receiver);
        let command = Command::TryInsert {
            key: key.clone(),
            entry: IdempotencyEntry::new(fingerprint, TTL),
            reply,
        };
        expect_that!(store.tx.send(command).await.is_ok(), is_true());

        let second = store
            .try_insert(&key, IdempotencyEntry::new(fingerprint, TTL))
            .await;

        expect_that!(
            second,
            ok(pat!(InsertResult::Claimed {
                fencing_token: anything()
            }))
        );
    }

    #[gtest]
    fn sweep_removes_expired_and_keeps_live() {
        let mut store = MemoryStoreActor::default();
        let expired = IdempotencyKey::try_new("lumumba").expect("valid key");
        let live = IdempotencyKey::try_new("achebe").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let _ = store.try_insert(
            expired.clone(),
            IdempotencyEntry::new(fingerprint, Duration::ZERO),
        );
        let _ = store.try_insert(live.clone(), IdempotencyEntry::new(fingerprint, TTL));

        std::thread::sleep(Duration::from_millis(1));
        store.sweep();

        expect_that!(store.contains(&expired), eq(false));
        expect_that!(store.contains(&live), eq(true));
    }

    #[gtest]
    fn complete_after_complete_is_rejected() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("chimamanda").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let InsertResult::Claimed { fencing_token } =
            store.try_insert(key.clone(), IdempotencyEntry::new(fingerprint, TTL))
        else {
            panic!("expected a fresh claim");
        };

        let first = IdempotencyEntry::new(fingerprint, TTL).complete(response(b"first"), TTL);
        let applied = store.complete(key.clone(), first, fencing_token);
        expect_that!(applied, eq(FencedOutcome::Applied));

        let second = IdempotencyEntry::new(fingerprint, TTL).complete(response(b"second"), TTL);
        let rejected = store.complete(key.clone(), second, fencing_token);
        expect_that!(
            rejected,
            eq(FencedOutcome::Rejected(Rejection::AlreadyCompleted))
        );

        let replay = store.try_insert(key, IdempotencyEntry::new(fingerprint, TTL));
        let InsertResult::Exists(ExistingEntry::Completed(entry)) = replay else {
            panic!("expected Exists(Completed), got {replay:?}")
        };
        expect_that!(entry.response().body, eq(&Bytes::from_static(b"first")));
    }

    #[gtest]
    fn foreign_token_after_complete_is_rejected() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("chimamanda").expect("valid key");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let InsertResult::Claimed { fencing_token } =
            store.try_insert(key.clone(), IdempotencyEntry::new(fingerprint, TTL))
        else {
            panic!("expected a fresh claim");
        };
        let completed = IdempotencyEntry::new(fingerprint, TTL).complete(response(b"first"), TTL);
        expect_that!(
            store.complete(key.clone(), completed, fencing_token),
            eq(FencedOutcome::Applied)
        );

        // The attempt that lost the key learns another attempt owns it, not that it expired.
        let foreign = FencingToken::new(fencing_token.run_id, fencing_token.sequence + 1);
        let late = IdempotencyEntry::new(fingerprint, TTL).complete(response(b"late"), TTL);
        expect_that!(
            store.complete(key.clone(), late, foreign),
            eq(FencedOutcome::Rejected(Rejection::FencingMismatch))
        );
        expect_that!(
            store.touch(&key, foreign, TTL),
            eq(FencedOutcome::Rejected(Rejection::FencingMismatch))
        );
        expect_that!(
            store.touch(&key, fencing_token, TTL),
            eq(FencedOutcome::Rejected(Rejection::AlreadyCompleted))
        );

        let replay = store.try_insert(key, IdempotencyEntry::new(fingerprint, TTL));
        let InsertResult::Exists(ExistingEntry::Completed(entry)) = replay else {
            panic!("expected Exists(Completed), got {replay:?}")
        };
        expect_that!(entry.response().body, eq(&Bytes::from_static(b"first")));
    }

    #[gtest]
    fn complete_with_foreign_fingerprint_is_rejected() {
        let mut store = MemoryStoreActor::default();
        let key = IdempotencyKey::try_new("chimamanda").expect("valid key");
        let claimed = DefaultFingerprintStrategy.compute("/submit", b"original");
        let InsertResult::Claimed { fencing_token } =
            store.try_insert(key.clone(), IdempotencyEntry::new(claimed, TTL))
        else {
            panic!("expected a fresh claim");
        };

        let foreign = DefaultFingerprintStrategy.compute("/submit", b"different");
        let completed = IdempotencyEntry::new(foreign, TTL).complete(response(b"ok"), TTL);
        let rejected = store.complete(key.clone(), completed, fencing_token);
        expect_that!(
            rejected,
            eq(FencedOutcome::Rejected(Rejection::FingerprintMismatch))
        );

        let replay = store.try_insert(key, IdempotencyEntry::new(claimed, TTL));
        expect_that!(
            replay,
            pat!(InsertResult::Exists(pat!(ExistingEntry::Processing(_))))
        );
    }

    #[gtest]
    fn try_build_rejects_invalid_config() {
        let zero_buffer = MemoryStore::builder().buffer(0).try_build();
        expect_that!(zero_buffer, err(pat!(MemoryStoreError::ZeroBuffer)));

        let zero_sweep = MemoryStore::builder()
            .sweep_interval(Duration::ZERO)
            .try_build();
        expect_that!(zero_sweep, err(pat!(MemoryStoreError::ZeroSweepInterval)));

        // A plain test has no Tokio runtime to spawn the task on.
        let no_runtime = MemoryStore::builder().try_build();
        expect_that!(no_runtime, err(pat!(MemoryStoreError::NoRuntime)));
    }

    #[gtest]
    #[tokio::test]
    async fn store_outliving_its_runtime_reports_task_stopped() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let store = MemoryStore::builder()
            .runtime(runtime.handle().clone())
            .try_build()
            .expect("build");
        expect_that!(store.is_healthy(), eq(true));

        // The task goes down with its runtime, so the command channel closes.
        runtime.shutdown_background();
        expect_that!(store.is_healthy(), eq(false));
        expect_that!(store.len().await, err(pat!(MemoryStoreError::TaskStopped)));
    }

    #[gtest]
    #[tokio::test]
    async fn close_stops_store_with_live_clone() {
        let store = MemoryStore::builder().try_build().expect("build");
        let clone = store.clone();

        tokio::time::timeout(Duration::from_secs(5), store.close())
            .await
            .expect("the store stops");

        expect_that!(clone.len().await, err(pat!(MemoryStoreError::TaskStopped)));
    }

    #[gtest]
    #[tokio::test]
    async fn full_store_rejects_new_key() {
        let store = MemoryStore::builder()
            .max_entries(1)
            .try_build()
            .expect("build");
        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let entry = IdempotencyEntry::new(fingerprint, TTL);
        let first = IdempotencyKey::try_new("achebe").expect("valid key");
        let second = IdempotencyKey::try_new("soyinka").expect("valid key");
        let _ = store.try_insert(&first, entry).await.expect("claim");

        let rejected = store.try_insert(&second, entry).await;
        let retried = store.try_insert(&first, entry).await;

        expect_that!(rejected, err(pat!(MemoryStoreError::Full)));
        expect_that!(retried, ok(pat!(InsertResult::Exists(_))));
    }

    #[gtest]
    #[tokio::test]
    async fn store_runs_with_largest_settings() {
        let store = MemoryStore::builder()
            .buffer(usize::MAX)
            .sweep_interval(Duration::MAX)
            .try_build()
            .expect("build");

        expect_that!(store.len().await, ok(eq(&0)));
    }

    #[gtest]
    #[tokio::test]
    async fn len_counts_live_entries() {
        let store = MemoryStore::builder().try_build().expect("build");
        expect_that!(store.len().await, ok(eq(&0)));
        expect_that!(store.is_empty().await, ok(eq(&true)));

        let fingerprint = DefaultFingerprintStrategy.compute("/submit", &[]);
        let first = IdempotencyKey::try_new("achebe").expect("valid key");
        let second = IdempotencyKey::try_new("soyinka").expect("valid key");
        let _ = store
            .try_insert(&first, IdempotencyEntry::new(fingerprint, TTL))
            .await
            .expect("claim");
        let _ = store
            .try_insert(&second, IdempotencyEntry::new(fingerprint, TTL))
            .await
            .expect("claim");
        expect_that!(store.len().await, ok(eq(&2)));

        store.purge(&first).await.expect("purge");
        expect_that!(store.len().await, ok(eq(&1)));
    }
}
