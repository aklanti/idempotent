//! The rules every [`IdempotencyStore`] follows, checked against a running store.

use std::time::Duration;

use bytes::Bytes;
use googletest::expect_that;
use googletest::matchers::eq;
use tokio::time;

use super::IdempotencyStore;
use super::InsertResult;
use crate::CachedResponse;
use crate::FencedOutcome;
use crate::Fingerprint;
use crate::IdempotencyEntry;
use crate::IdempotencyKey;
use crate::Metadata;
use crate::entry::Completed;
use crate::entry::ExistingEntry;
use crate::fencing_token::FencingToken;
use crate::fencing_token::Rejection;

const FINGERPRINT: Fingerprint = Fingerprint::new(1);
const TTL: Duration = Duration::from_mins(1);
const SHORT_TTL: Duration = Duration::from_millis(10);

/// Checks every rule. The store must be empty.
pub async fn check(store: &impl IdempotencyStore) {
    claimed_key_returns_its_entry(store).await;
    completed_key_keeps_its_response(store).await;
    foreign_token_is_rejected(store).await;
    foreign_fingerprint_is_rejected(store).await;
    expired_claim_is_replaced(store).await;
    touch_and_complete_set_ttl(store).await;
    removed_key_is_free(store).await;
}

async fn claimed_key_returns_its_entry(store: &impl IdempotencyStore) {
    let key = key("claimed");
    claim(store, &key, TTL).await;

    let ExistingEntry::Processing(entry) = existing(store, &key).await else {
        panic!("expected a processing entry");
    };

    expect_that!(entry.fingerprint, eq(FINGERPRINT));
    expect_that!(entry.ttl, eq(TTL));
}

async fn completed_key_keeps_its_response(store: &impl IdempotencyStore) {
    let key = key("completed");
    let token = claim(store, &key, TTL).await;

    let first = complete(store, &key, completed(b"first", TTL), token).await;
    let second = complete(store, &key, completed(b"second", TTL), token).await;
    let touched = touch(store, &key, token, TTL).await;
    let removed = remove(store, &key, token).await;

    expect_that!(first, eq(FencedOutcome::Applied));
    let rejected = FencedOutcome::Rejected(Rejection::AlreadyCompleted);
    expect_that!(second, eq(rejected));
    expect_that!(touched, eq(rejected));
    expect_that!(removed, eq(rejected));
    expect_that!(cached(store, &key).await, eq(&response(b"first")));
}

async fn foreign_token_is_rejected(store: &impl IdempotencyStore) {
    let key = key("foreign-token");
    let token = claim(store, &key, TTL).await;
    let foreign = FencingToken::new(token.run_id, token.sequence + 1);
    let mismatch = FencedOutcome::Rejected(Rejection::FencingMismatch);

    let late = complete(store, &key, completed(b"late", TTL), foreign).await;
    expect_that!(late, eq(mismatch));
    expect_that!(touch(store, &key, foreign, TTL).await, eq(mismatch));
    expect_that!(remove(store, &key, foreign).await, eq(mismatch));

    // The attempt that lost the key learns another attempt completed it, not that it expired.
    let applied = complete(store, &key, completed(b"first", TTL), token).await;
    expect_that!(applied, eq(FencedOutcome::Applied));
    let late = complete(store, &key, completed(b"late", TTL), foreign).await;
    expect_that!(late, eq(mismatch));
    expect_that!(touch(store, &key, foreign, TTL).await, eq(mismatch));
    expect_that!(remove(store, &key, foreign).await, eq(mismatch));
    expect_that!(cached(store, &key).await, eq(&response(b"first")));
}

async fn foreign_fingerprint_is_rejected(store: &impl IdempotencyStore) {
    let key = key("foreign-fingerprint");
    let token = claim(store, &key, TTL).await;
    let foreign =
        IdempotencyEntry::new(Fingerprint::new(2), TTL).complete(response(b"foreign"), TTL);

    let rejected = complete(store, &key, foreign, token).await;
    let applied = complete(store, &key, completed(b"first", TTL), token).await;

    expect_that!(
        rejected,
        eq(FencedOutcome::Rejected(Rejection::FingerprintMismatch))
    );
    expect_that!(applied, eq(FencedOutcome::Applied));
}

async fn expired_claim_is_replaced(store: &impl IdempotencyStore) {
    let key = key("expired");
    let old = claim(store, &key, SHORT_TTL).await;
    time::sleep(SHORT_TTL * 5).await;

    let expired = FencedOutcome::Rejected(Rejection::KeyExpired);
    let late = complete(store, &key, completed(b"late", TTL), old).await;
    expect_that!(late, eq(expired));
    expect_that!(touch(store, &key, old, TTL).await, eq(expired));
    expect_that!(remove(store, &key, old).await, eq(expired));

    let new = claim(store, &key, TTL).await;
    let late = complete(store, &key, completed(b"late", TTL), old).await;
    let applied = complete(store, &key, completed(b"new", TTL), new).await;

    expect_that!(
        late,
        eq(FencedOutcome::Rejected(Rejection::FencingMismatch))
    );
    expect_that!(applied, eq(FencedOutcome::Applied));
}

async fn touch_and_complete_set_ttl(store: &impl IdempotencyStore) {
    let touched = key("touched");
    let token = claim(store, &touched, TTL).await;
    let outcome = touch(store, &touched, token, SHORT_TTL).await;
    expect_that!(outcome, eq(FencedOutcome::Applied));

    let finished = key("finished");
    let token = claim(store, &finished, TTL).await;
    let outcome = complete(store, &finished, completed(b"done", SHORT_TTL), token).await;
    expect_that!(outcome, eq(FencedOutcome::Applied));

    time::sleep(SHORT_TTL * 5).await;

    claim(store, &touched, TTL).await;
    claim(store, &finished, TTL).await;
}

async fn removed_key_is_free(store: &impl IdempotencyStore) {
    let key = key("removed");
    let token = claim(store, &key, TTL).await;
    let removed = remove(store, &key, token).await;
    expect_that!(removed, eq(FencedOutcome::Applied));

    let token = claim(store, &key, TTL).await;
    let outcome = complete(store, &key, completed(b"done", TTL), token).await;
    expect_that!(outcome, eq(FencedOutcome::Applied));
    store.purge(&key).await.expect("purge");

    claim(store, &key, TTL).await;
}

fn key(value: &str) -> IdempotencyKey {
    IdempotencyKey::try_new(value).expect("valid key")
}

const fn response(body: &'static [u8]) -> CachedResponse {
    CachedResponse::new(200, Metadata::new(), Bytes::from_static(body))
}

const fn completed(body: &'static [u8], ttl: Duration) -> IdempotencyEntry<Completed> {
    IdempotencyEntry::new(FINGERPRINT, TTL).complete(response(body), ttl)
}

/// Claims a free key.
async fn claim(store: &impl IdempotencyStore, key: &IdempotencyKey, ttl: Duration) -> FencingToken {
    let entry = IdempotencyEntry::new(FINGERPRINT, ttl);
    match store.try_insert(key, entry).await.expect("claim") {
        InsertResult::Claimed { fencing_token } => fencing_token,
        InsertResult::Exists(existing) => panic!("expected {key} to be free, got {existing:?}"),
    }
}

/// Returns the entry of a key that is not free.
async fn existing(store: &impl IdempotencyStore, key: &IdempotencyKey) -> ExistingEntry {
    let entry = IdempotencyEntry::new(FINGERPRINT, TTL);
    match store.try_insert(key, entry).await.expect("claim") {
        InsertResult::Claimed { .. } => panic!("expected {key} to have an entry"),
        InsertResult::Exists(existing) => existing,
    }
}

/// Returns the cached response of a completed key.
async fn cached(store: &impl IdempotencyStore, key: &IdempotencyKey) -> CachedResponse {
    match existing(store, key).await {
        ExistingEntry::Completed(entry) => entry.into_response(),
        ExistingEntry::Processing(entry) => panic!("expected {key} to be completed, got {entry:?}"),
    }
}

async fn complete(
    store: &impl IdempotencyStore,
    key: &IdempotencyKey,
    entry: IdempotencyEntry<Completed>,
    token: FencingToken,
) -> FencedOutcome {
    store.complete(key, entry, token).await.expect("complete")
}

async fn touch(
    store: &impl IdempotencyStore,
    key: &IdempotencyKey,
    token: FencingToken,
    ttl: Duration,
) -> FencedOutcome {
    store.touch(key, token, ttl).await.expect("touch")
}

async fn remove(
    store: &impl IdempotencyStore,
    key: &IdempotencyKey,
    token: FencingToken,
) -> FencedOutcome {
    store.remove(key, token).await.expect("remove")
}
