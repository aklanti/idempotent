# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [4.0.0](https://github.com/aklanti/idempotent/compare/v3.0.0...v4.0.0) - 2026-12-25

### Breaking changes

- Leave the claim in place when an owned claim or its future is dropped, where a dropped one freed the key and a retry could run the side effect twice
- Replace `OwnedClaimGuard::leave` with `release` on both guards, which frees the key; dropping a guard now does what `leave` did
- Replace `ValkeyError::Connection` with `Command`, for a command the server rejects, and `Unavailable`, for a server that cannot be reached or does not reply in time
- Remove the `ToRedisArgs` impl of `Fingerprint`
- Add `Rejection::AlreadyCompleted`, which `complete` and `touch` report for a claim that already completed, where they reported `KeyExpired`
- Keep a completed entry on `remove`, which reports `AlreadyCompleted`; `purge` deletes one
- Replace `keep_alive` on both guards with `run`, which drives the work and renews the lease up to the ceiling set on the builder
- Add `replay` to `ExecutionOutcome::Fenced`, the outcome a retry gets when another attempt owns the key
- Rename `IdempotencyKey::new` to `try_new`
- Replace the `Default` impl of `IdempotencyKey`, which returned a new random key each call, with `from_uuid`; the `uuid` feature no longer enables `v4`
- Accept only visible ASCII in a key, a scope and a store prefix, where spaces and non-ASCII characters were accepted
- Remove `Operation`; `fingerprint`, `fingerprint_with` and `FingerprintStrategy::compute` take the operation as `&str`
- Remove the `Send + Sync + 'static` supertraits of `FingerprintStrategy`; `IdempotencyLayer::fingerprint_strategy` asks for them
- Add a second type parameter to `ExecutionError`, the side effect's own error type, which `SideEffect` now contains unboxed; `execute_or_replay` takes a side effect with any error type, and `into_side_effect_error` is removed
- Replace `ExecutionError::Payload` with `Encode`, for a response that could not be encoded after the side effect ran, and `Decode`, for a cached response that could not be read back before anything ran
- Mark the outcomes, the builders and the guards `#[must_use]`
- Free the key for a response with the new `middleware::Unprocessed` extension, where `cache-control: no-store` freed it; a `no-store` response is cached
- Free the key for a 401, 425 or 429 response, where it was cached
- Stop storing and replaying a `set-cookie` header
- Send 422 for a key reused with a different request, where it was 400
- Reject a request with two idempotency-key headers with 400, `IdempotencyRejection::DuplicateKey`, where the first one was used
- Give `Error::KeyTooLong` the fields `len` and `max`; under a principal they are the client key's own length and its limit of 222
- Rename the middleware's span to `IdempotencyService::call` and its `http.method` field to `http.request.method`, and record the rejection's code as the `outcome` of a rejected request
- Take a hook that returns any `AsRef<str>` in `IdempotencyLayer::principal`, which adds a second type parameter
- Stop the store for every clone on `MemoryStore::close`, which waited for the last clone to drop, or returned early on a second call
- Cap `MemoryStore` at 100,000 entries, where it grew without bound; `MemoryStoreBuilder::max_entries` sets the cap, and a new key at the cap is rejected with `MemoryStoreError::Full`
- Remove the `serde` derives of `IdempotencyEntry`, which no entry could use, and the `From<ReplayOutcome>` impl of `ExecutionOutcome`
- Replace `IdempotencyLayer::tracker` with `drain`, a future that completes once every request with a key has finished
- Wrap a service with any request and response body that has `Bytes` data, where both had to implement `From<Bytes>`; the wrapped service receives `Request<IdempotencyBody<_>>` and the layer returns `Response<IdempotencyBody<_>>`

### Fixes

- Retry a failed lease renewal before the lease ends, where one failed renewal lost it
- Stop recording the cached response in a tracing span on every Valkey replay, and leave the metadata and body out of the `Debug` output of `CachedResponse`
- Connect to a `rediss://` URL with aws-lc-rs, where the build panicked unless the program selected a rustls provider
- Bound every Valkey command and the build of the store, a wait for a reconnect included, and set TCP keepalive on a connection made from a URL
- Cap a TTL at thirty years, where a larger one left a claim without an expiry
- Try a completion once more after a store error, where one failed write left the response uncached and the retry after the lease ran the side effect again
- Free a claim in the memory store when nobody received its token
- Renew the lease of a guard from `try_insert`, where the builder's `keep_alive` was ignored
- Write a digest of the key to spans and logs, where the key itself was written
- Write a store error to spans and logs with its cause, where only the outer message was written
- Abandon an upload whose response future is dropped before the key is claimed, where its task read on and kept its permit, and reject a request whose declared body is over the cap before a task starts
- Send 413 for a body over a limit set outside the layer, where it was 400
- Stop storing the response headers that the `connection` header lists
- Clone the wrapped service only for a request with a key, where every request paid for a clone
- Depend on `axum-core`, `tower-layer` and `tower-service` in place of `axum` and `tower`
- Accept any buffer and sweep interval in `MemoryStoreBuilder`, where a large one panicked
- Accept any cap in `IdempotencyLayer::max_in_flight`, where one over the semaphore's maximum panicked
- Complete the key with a 409, `IdempotencyRejection::ResponseNotCached`, for a response that is streaming, over the cap or fails to read, where the claim lapsed and a later retry ran the handler again

### Features

- Re-export `redis` from the `valkey` module
- Add `complete_or_reclaim` to both guards, with its `CacheOutcome`
- Implement `FromStr`, `TryFrom<String>`, `AsRef<str>`, `Borrow<str>` and `Ord` for `IdempotencyKey`, and `From<IdempotencyKey>` for `String`
- Add `Fingerprint::get`, and `with_fingerprint` on both claim builders for a fingerprint computed elsewhere
- Implement `Debug` for the builders, the guards and the claim outcomes, `Clone`, `PartialEq` and `Eq` for `Error`, `MemoryStoreError`, `ExecutionOutcome` and `CacheOutcome`, and `Hash` for `FencingToken` and `Fingerprint`
- Implement `Copy` for `IdempotencyEntry<Processing>`
- Implement `Display`, `Error` and `From<Error>` for `IdempotencyRejection`
- Extract `Option<IdempotencyKey>` in an axum handler
- Implement `Extend` and `IntoIterator` for `Metadata`, add `len` and `is_empty`, and take `impl Into<Bytes>` in `append`

## [3.0.0](https://github.com/aklanti/idempotent/compare/v2.0.0...v3.0.0) - 2026-11-07

### Breaking changes

- Require a principal decision on `IdempotencyLayer`: it wraps a service only after `principal`, which replaces `scope`, or `without_principal`, which declares a single client
- Add a second type parameter to `IdempotencyLayer`, `PrincipalUnset` until that decision and `PrincipalSet` after it, so code that writes the layer's type out must state it
- Replace `middleware::stored_key` with `IdempotencyKey::with_principal` in the core crate, which rejects an empty principal with `Error::EmptyPrincipal`
- Separate a principal from its key with `:` instead of `/`, so a principal path cannot be built from a client key or a scope; entries cached under a scope before the upgrade expire unused
- Rename `IdempotencyRejection::MissingScope` to `MissingPrincipal`, and its code from `missing-scope` to `missing-principal`
- Hash a principal with the new `aws-lc-rs` feature, on by default, where `middleware` enabled the `sha2` dependency itself
- Gate `IdempotencyKey::with_principal` and `IdempotencyLayer::principal` on the `aws-lc-rs` feature, so a build with default features off must enable it
- MSRV is now 1.100

## [2.0.0](https://github.com/aklanti/idempotent/compare/v1.1.0...v2.0.0) - 2026-09-16

### Breaking changes

- Replace `run` with a payload: `execute_or_replay` takes any `Cacheable` side effect, `Json` caches a value as JSON, and `json()` on both builders is the same thing without the wrapper, so one verb covers both payloads and `RunError` is gone
- Parameterize `ExecutionOutcome` over the response it holds, defaulting to `CachedResponse`, and add `map` to change it
- Report a value claim's in flight, reuse, and supersession as outcomes rather than errors, matching the response path, where supersession is `Fenced`
- Add `ExecutionError::Payload` for a value that cannot be encoded or decoded, and `ExecutionError::into_side_effect_error`, which takes the side effect's own error back out of the box
- Report a fencing mismatch from `complete` and `touch` for a token another attempt replaced, including on a key that attempt already completed, where a completed key reported an expired key
- State in `IdempotencyStore::complete` which outcome each case reports, so a store written outside the crate matches the built-in ones
- Move the claim builders and their outcomes from `store::claim` to `claim`, since they sit over a store rather than in one; the crate root re-exports them as before
- Split `FencedOutcome` into `Applied` and `Rejected(Rejection)`, where `Rejection` holds the three refusals, and type `ExecutionOutcome::Fenced`'s field as a `Rejection`, so an outcome that cannot be applied can no longer say it was; `Rejection` converts into `FencedOutcome`

### Fixes

- Cache the response under a fresh claim when a completion is rejected and the key is free, so a lapsed claim no longer costs a second run of the side effect, on every entry point
- Stop sending a handler's response after another request took its key, and replay that request's cached response instead, or send 409 while it is still running

## [1.1.0](https://github.com/aklanti/idempotent/compare/v1.0.0...v1.1.0) - 2026-09-14

### Features

- Add `run` on both claim builders under the `json` feature, which runs a side effect that produces a value, stores the value as JSON, and returns it to retries.

## [1.0.0](https://github.com/aklanti/idempotent/compare/v0.3.0...v1.0.0) - 2026-09-12

### Breaking changes

- Rename `IdempotencyError` to `Error`, with `EmptyKey`, `KeyTooLong`, `InvalidKey`, `EmptyScope`, and `InvalidScope` in place of `InvalidKey(String)`
- Reject a control character, `:`, or `/` in an `IdempotencyKey`, the separators of a store prefix and of a scope, and drop its serde derives
- Remove `IdempotencyConfig`; the leases are arguments of `claim` and `complete`, and the fingerprint strategy an argument of `fingerprint_with`
- Drop `async-trait` from `IdempotencyStore` for `impl Future` return types; `complete` and `remove` return a `FencedOutcome`, `remove` takes the fencing token, and the trait gains `touch` and `purge`
- Take the fencing token out of the entry: `Processing` is a unit state, `IdempotencyEntry::fencing_token` and `fingerprint_matches` are gone, and `InsertResult::Claimed` holds the token
- Make `IdempotencyEntry::complete` take the completed lease, so a completed entry cannot exist without its replay lease, and drop that argument from `IdempotencyStore::complete`
- Make `FencingToken` a server run id and a sequence number issued by the store, in place of a random `u64` with `new()` and `Default`
- Widen `Fingerprint` to 128 bits and separate the operation from the body in the hash, so an operation with an empty body no longer collides with a shorter operation and a body
- Store `Metadata` as an ordered list of names and `Bytes` values instead of a `HashMap<String, Vec<u8>>`, with `append`, `get`, `iter`, and `FromIterator`
- Replace `MemoryStore::new(buffer, sweep_interval)` with `MemoryStore::builder()` and `try_build`, which fails with `MemoryStoreError` on a zero buffer, a zero sweep interval, or a missing runtime instead of panicking
- Replace `ValkeyStore::new` and `with_prefix` with the `with_client`, `with_connection_manager`, and `with_url` builders, and rename `key_prefix` to `prefix`, which rejects a reserved character with `ValkeyError::InvalidPrefix`
- Remove the `tokio` feature; tokio is a dependency of the crate, and `memory` needs no feature to enable it
- Mark `Error` and `CachedResponse` `#[non_exhaustive]`; `CachedResponse::new` builds one from its status code, metadata, and body

### Features

- Add `ClaimBuilder` and `OwnedClaimBuilder` behind `IdempotencyStore::claim` and `claim_owned`, with `fingerprint`, `fingerprint_with`, `try_insert`, and `execute_or_replay`, which claims the key, runs the side effect, caches its response, and answers a retry with an `ExecutionOutcome`
- Add `ClaimGuard` and `OwnedClaimGuard`, with `touch`, `complete`, and `keep_alive`; a dropped owned guard frees its claim, and `OwnedClaimGuard::leave` keeps it until its lease ends
- Add `FencedOutcome`, the store's verdict on a completion, a touch, or a removal, and `ExecutionOutcome::Fenced`, which includes the response the side effect produced when the store rejected the completion
- Add `FencedOutcome::FingerprintMismatch`; a completion whose fingerprint differs from the claim's is rejected, as is a completion of an entry already completed
- Add `FencingToken::new` and `Fingerprint::new`, so a store or a fingerprint strategy can be implemented outside the crate
- Add `Operation`, the method, path, and query a fingerprint hashes; `FingerprintStrategy::compute` takes one, and `fingerprint` and `fingerprint_with` accept anything that converts into it
- Add `fingerprint::body`, which encodes any `Hash` value as fingerprint bytes
- Add `IdempotencyKey::scoped` and `into_scoped`, deriving a child key for one sub-operation, and `Display` for the key
- Add `ExistingEntry::replay` and `ReplayOutcome`, the answer to a retry from the entry that holds the key
- Add `ExecutionError::Completion`, which includes the response when the store fails after the side effect ran
- Add `keep_alive` on both claim builders, renewing the processing lease while the side effect runs up to a ceiling
- Add `MemoryStore::is_healthy`, `close`, `len`, and `is_empty`, a `runtime` setter on its builder, and `Debug` for both stores
- Add `ValkeyStore::ping`, and bound every connection attempt and command with `connection_timeout` and `response_timeout`, five seconds by default
- Add the `middleware` feature: `IdempotencyLayer` wraps a Tower service so that a request with an idempotency key runs once and replays after, `IdempotencyRejection` is what the layer sends on its own, and `stored_key` is the key the store holds under a scope
- Add the `axum` feature: `IdempotencyRejection` is an `IntoResponse` and `IdempotencyKey` a `FromRequestParts` extractor
- Add `TryFrom<&HeaderValue>` for `IdempotencyKey` under the `middleware` feature
- Re-export the claim, guard, and outcome types and the `memory` and `valkey` modules from the crate root

### Fixes

- Fence `remove` on the token, so a claim is only removed by the attempt that holds it
- Extend the processing lease with `touch`, so a handler that outlives the lease is not overtaken by a retry
- Issue Valkey fencing tokens from the server's run id and a counter, so a claim made after a restart never gets the token of an earlier one, and the counter is monotonic across calls
- Compare the fingerprint when completing on Valkey, and report a missing key and a completed key as distinct rejections
- Mark a claim in progress on Valkey when it is created, and check for the entry rather than its status on replay
- Fix a replay bug on Valkey when extending a TTL
- Compile each Lua script once

### Chores

- Bump the MSRV to 1.98.0
- Remove `async-trait`, `rand`, and `proptest`
- Enable optional dependencies only in the features that use them
- Run doctests with all features

## [0.3.0](https://github.com/aklanti/idempotent/compare/v0.2.0...v0.3.0) - 2026-03-07

### Features

- Add a Valkey or Redis backed idempotency store

### Chores

- Bump MSRV to 1.94
- Bump GitHub actions versions 
