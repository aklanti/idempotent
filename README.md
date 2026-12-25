[![Build Status][badge-actions]][url-actions]
[![Crates.io][badge-crate]][url-crate]
[![Documentation][badge-docs]][url-docs]
[![MPL-2.0 license][badge-license]][url-license]

# idempotent

Runs a side effect once for each idempotency key and replays its response to every retry within the TTL. An attempt that fails or dies part way can run again, as [Side effects that cannot be undone](#side-effects-that-cannot-be-undone) explains.

## Highlights

- **Claim, run, cache in one call:** `execute_or_replay` claims the key, runs your side effect once, caches its response, and replays it to every retry within the TTL
- **Typestate entries:** `Processing` → `Completed` is checked at compile time, so an entry cannot be completed twice or without its replay lease
- **Fencing tokens:** a completion from an attempt that lost its claim is rejected, also when a Valkey restart lost the claim
- **Fingerprint matching:** a retry with a different request than the original is rejected; ships with an xxHash3 default, implement `FingerprintStrategy` for your own
- **Pluggable stores:** an in-memory store and a Valkey/Redis store; implement [`IdempotencyStore`][url-docs-store] for another backend
- **UUID keys:** `IdempotencyKey::from_uuid` takes a UUID the caller generated

## Usage

Add to your `Cargo.toml`

```toml
[dependencies]
idempotent = { version = "4.0.0", features = ["memory"] }
```

### Quick example

A wallet asks an issuer for a credential and retries when the response is lost. The issuer signs the credential once and hands the same one to every retry.

```rust
use std::time::Duration;

use idempotent::memory::MemoryStore;
use idempotent::CachedResponse;
use idempotent::ExecutionOutcome;
use idempotent::IdempotencyKey;
use idempotent::IdempotencyStore;
use idempotent::Metadata;

/// Signs the credential and returns it as the response to cache.
async fn issue_credential() -> std::io::Result<CachedResponse> {
    Ok(CachedResponse::new(
        201,
        Metadata::new(),
        br#"{"type": "UniversityDegreeCredential", "proof": "..."}"#.to_vec().into(),
    ))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = MemoryStore::builder().try_build()?;
    let key = IdempotencyKey::try_new("offer-8f21")?;
    let request = br#"{"holder": "did:web:alice.example", "type": "UniversityDegreeCredential"}"#;

    let outcome = store
        .claim(&key, Duration::from_secs(30))
        .fingerprint("POST /credentials/issue", request)
        .execute_or_replay(Duration::from_hours(24), |_token| issue_credential())
        .await?;

    match outcome {
        ExecutionOutcome::Executed(credential) => println!("issued: {}", credential.status_code),
        ExecutionOutcome::Replayed(credential) => println!("same credential again: {}", credential.status_code),
        ExecutionOutcome::InFlight => println!("the first request is still signing it"),
        ExecutionOutcome::FingerprintMismatch => println!("the key was reused for a different request"),
        ExecutionOutcome::Fenced { rejection, .. } => println!("issued, but the claim was lost: {rejection:?}"),
    }
    Ok(())
}
```

The first request claims the key for 30 seconds while the credential is signed, then caches it for a day. Every retry within that day gets the same credential. A retry while the first is still signing gets `InFlight`, and the same key with a different body gets `FingerprintMismatch`. If signing fails, the claim expires and a later retry tries again. `Fenced` is the rare case where the lease lapsed and another request took the key first, so the credential was issued but never cached.

For control over each step, `try_insert` returns a `ClaimGuard`. Its `run` drives the work, `touch` extends the lease by hand, and `complete_or_reclaim` caches the response, claiming the key again if the claim lapsed. For a side effect slower than the processing lease, `keep_alive` on the builder renews the lease while `execute_or_replay` or the guard's `run` drives it, up to a ceiling. Past the ceiling the lease lapses, so the next attempt can take the key.

### Values instead of responses

With the `json` feature, `json()` takes a side effect that returns your own type, cached as JSON in the response body. The outcome is the same one the response path returns, with your type in place of a response.

```rust
use std::time::Duration;

use idempotent::memory::MemoryStore;
use idempotent::ExecutionOutcome;
use idempotent::IdempotencyKey;
use idempotent::IdempotencyStore;
use serde::Deserialize;
use serde::Serialize;

#[derive(Serialize, Deserialize)]
struct Credential {
    id: String,
}

async fn sign() -> std::io::Result<Credential> {
    Ok(Credential { id: "cred-1".to_owned() })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = MemoryStore::builder().try_build()?;
    let key = IdempotencyKey::try_new("offer-8f21")?;

    let outcome = store
        .claim(&key, Duration::from_secs(30))
        .fingerprint("POST /credentials/issue", b"{}")
        .json()
        .execute_or_replay(Duration::from_hours(24), |_token| sign())
        .await?;

    match outcome {
        ExecutionOutcome::Executed(credential) => println!("issued {}", credential.id),
        ExecutionOutcome::Replayed(credential) => println!("same credential again: {}", credential.id),
        ExecutionOutcome::Fenced { response, .. } => println!("issued {} but never cached", response.id),
        ExecutionOutcome::InFlight => println!("the first request is still signing it"),
        ExecutionOutcome::FingerprintMismatch => println!("the key was reused for a different request"),
    }
    Ok(())
}
```

Returning `Json(value)` from the side effect does the same thing without the builder step, and any type can be cached by implementing `Cacheable`. A failing side effect comes back in `ExecutionError::SideEffect` with its own error type.

### Owned claims

`claim_owned` returns a builder whose futures own a clone of the store and the key, so a claim can live in a struct, move into a spawned task, or run on another runtime. Dropping a claim, owned or borrowed, leaves it in place until its lease expires, because the side effect may have run. When nothing ran, `release` on the guard frees the key at once.

```rust
use std::time::Duration;

use idempotent::memory::MemoryStore;
use idempotent::IdempotencyKey;
use idempotent::IdempotencyStore;
use idempotent::OwnedClaimOutcome;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = MemoryStore::builder().try_build()?;
    let key = IdempotencyKey::try_new("offer-8f21")?;

    let claimed = tokio::spawn(async move {
        store
            .claim_owned(key, Duration::from_secs(30))
            .fingerprint("POST /credentials/issue", b"{}")
            .try_insert()
            .await
    })
    .await??;

    if let OwnedClaimOutcome::Claimed(guard) = claimed {
        guard.release().await?;
    }
    Ok(())
}
```

### Fingerprinting a typed request

The fingerprint covers the operation and the request bytes. When the request is already a value, `fingerprint::body` hashes it through `Hash`, so the order and the formatting of the client's encoding do not matter. The bytes follow the Rust type, so a change to its fields, or a new compiler or target, changes them, and a retry of a request cached before the change gets `FingerprintMismatch`:

```rust
use std::time::Duration;

use idempotent::fingerprint;
use idempotent::memory::MemoryStore;
use idempotent::IdempotencyKey;
use idempotent::IdempotencyStore;

#[derive(Hash)]
struct IssueRequest {
    holder: String,
    credential_type: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = MemoryStore::builder().try_build()?;
    let key = IdempotencyKey::try_new("cred-offer-123")?;
    let request = IssueRequest {
        holder: "did:web:alice.example".to_owned(),
        credential_type: "UniversityDegreeCredential".to_owned(),
    };

    let _claim = store
        .claim(&key, Duration::from_secs(30))
        .fingerprint("POST /credentials/issue", &fingerprint::body(&request))
        .try_insert()
        .await?;
    Ok(())
}
```

### The outcome of a retry

| The key has | The retry's fingerprint | Result |
|---|---|---|
| a running request | the same | `InFlight`: send 409 and let the client retry later |
| a cached response | the same | `Replayed`: return the cached response |
| either | different | `FingerprintMismatch`: send 422, the key was reused for another request |

### Choosing keys and leases

- One key per operation, generated by the client: a UUID v4 or v7, passed to `IdempotencyKey::from_uuid`. A retry reuses the key; a new operation gets a new key. Fingerprints are 128-bit xxHash3, so a collision between two different requests with one key is negligible.
- The processing lease is the time a claim outlives a worker that died with it; a minute is typical. It must be much longer than a store round trip. With a zero lease, two requests with one key both run the side effect. `keep_alive` renews it while the side effect runs, and `ClaimGuard::touch` extends it by hand.
- The completed lease is the time a retry can replay the response: hours to a day, to match the time your clients keep retrying.

### Side effects that cannot be undone

A credential issued twice is two valid credentials in circulation, and a card charged twice is two charges. Complete the claim only when the side effect fully succeeded. If it fails part way, return an error from the side effect so the claim is left to expire, and reconcile before it does. The library cannot know what the side effect did.

If the process dies after the side effect ran but before the completion was stored, the retry runs the side effect again. A completion that fails with a store error is tried once more, and when that fails too the claim is left to expire with the same result. At-most-once is guaranteed only when the side effect and its completion share a failure domain, such as a database transaction that writes both, or when the side effect is itself idempotent.

### Running on Valkey

Enable AOF persistence (`appendonly yes`) and disable eviction (`maxmemory-policy noeviction`), because an evicted key loses its claim and the retry runs again. Valkey Cluster is not supported, because the claim script writes the entry and the fencing-token counter, two keys in different slots, which a cluster rejects. With `appendfsync everysec` a crash can still lose the last second of claims; `appendfsync always` closes that window at one fsync per claim.

Use a single node. Failover, by Sentinel or by hand, is not supported. The server confirms a claim before a replica has it, so a failover can lose the claim of an attempt that is still running, and in a network split two primaries can grant the same key. Either way the side effect can run twice. The fencing token protects only the cached response. After a demotion the old primary rejects writes, and every new claim fails until its connection drops. Restart it before it is promoted again, because it keeps its run id until then and could repeat a token.

A restricted user needs `EVALSHA`, `SCRIPT LOAD`, `INFO`, `HMGET`, `HSET`, `INCR`, `PEXPIRE`, `DEL` and `PING`. `INFO` is in the `@dangerous` category, which a hardened server may block, and without it every new claim fails.

`with_url` builds a store from a connection string; `with_client` and `with_connection_manager` take a redis client or a manager the application already has. Building the store and each command are bounded, five seconds each by default, a wait for a reconnect included. A connection made from a URL has TCP keepalive on, and a `rediss://` URL connects over TLS with aws-lc-rs:

```rust,no_run
use std::time::Duration;

use idempotent::valkey::ValkeyStore;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _store = ValkeyStore::with_url("redis://127.0.0.1:6379")
        .prefix("issuer")
        .connection_timeout(Duration::from_secs(2))
        .response_timeout(Duration::from_secs(2))
        .try_build()
        .await?;
    Ok(())
}
```

### Using the middleware

With the `middleware` feature, `IdempotencyLayer` wraps a Tower service over `http` types whose bodies have `Bytes` data, and with `axum` it goes straight into `Router::layer`. A request with an idempotency-key header runs once and replays after. A retry while the first request runs gets 409, and a key reused with a different body gets 422. Handlers run to completion in their own tasks, so a client that disconnects cannot cancel one mid side effect.

```rust,no_run
use axum::Router;
use axum::routing::post;
use idempotent::IdempotencyKey;
use idempotent::memory::MemoryStore;
use idempotent::middleware::IdempotencyLayer;

/// The identity an authentication layer outside this one verified.
#[derive(Clone)]
struct ActingUser {
    id: String,
}

async fn issue(key: IdempotencyKey) -> String {
    format!("issued under {key}")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let layer = IdempotencyLayer::new(MemoryStore::builder().try_build()?).principal(|parts| {
        let acting_user: Option<&ActingUser> = parts.extensions.get();
        acting_user.map(|acting_user| acting_user.id.clone())
    });
    let drain = layer.drain();
    let app: Router = Router::new().route("/credentials", post(issue)).layer(layer);

    // Serve `app`. Once the listener has stopped, drain the handlers still running.
    drain.await;
    Ok(())
}
```

The layer does not wrap a service until you say where principals come from. `principal` binds every key to the principal a hook finds, so one client cannot replay another's response, and `without_principal` declares a single client. Outside the layer, `IdempotencyKey::with_principal` builds the same key. Authentication runs outside the layer and the hook reads the identity it verified, because a replay never reaches the wrapped service. Everything the handler returns is cached, failures included. A handler that rejected a request before doing anything puts `Unprocessed` in its response's extensions, and the layer frees the key, as it does for a 401, 425 or 429. A `set-cookie` header is never stored. A handler that outlives its lease can lose the key to another request. It then sends that request's cached response, or 409 while it is still running, rather than its own. The [middleware module docs][url-middleware] cover capacity, limits, and shutdown.

## Optional features

- **middleware:** `IdempotencyLayer`, a Tower layer for HTTP services
- **axum:** `IdempotencyRejection` as a response and `IdempotencyKey` as an extractor
- **json:** `json()` on the claim builders and `Json`, which cache a side effect's value as JSON and return it to retries
- **memory:** the in-memory store, for development or a single process, capped at 100,000 entries unless `max_entries` says otherwise
- **valkey:** the Valkey/Redis store, using Lua scripts for atomic operations
- **tracing:** instruments store operations with [`tracing`][url-tracing] spans and events
- **serde:** derives [`Serialize`][url-serde-serialize] and [`Deserialize`][url-serde-deserialize] on `CachedResponse`, `Metadata`, `Fingerprint`, and `FencingToken`
- **uuid:** `IdempotencyKey::from_uuid`, on by default
- **aws-lc-rs:** hashes a principal with AWS-LC's SHA-256 for `IdempotencyKey::with_principal` and `IdempotencyLayer::principal`, on by default

## Supported Rust versions

The minimum supported Rust version is **1.100.0**.

## License

Unless otherwise noted, this project is licensed under the [Mozilla Public License Version 2.0][url-license].

[badge-actions]: https://github.com/aklanti/idempotent/workflows/CI/badge.svg
[url-actions]: https://github.com/aklanti/idempotent/actions/workflows/main.yaml
[badge-crate]: https://img.shields.io/crates/v/idempotent
[url-crate]: https://crates.io/crates/idempotent
[badge-docs]: https://img.shields.io/docsrs/idempotent/latest
[url-docs]: https://docs.rs/idempotent/latest/idempotent
[url-docs-store]: https://docs.rs/idempotent/latest/idempotent/trait.IdempotencyStore.html
[badge-license]: https://img.shields.io/badge/License-MPL_2.0-blue.svg
[url-license]: https://github.com/aklanti/idempotent/blob/main/LICENSE
[url-middleware]: https://docs.rs/idempotent/latest/idempotent/middleware/index.html
[url-serde-serialize]: https://docs.rs/serde/1/serde/trait.Serialize.html
[url-serde-deserialize]: https://docs.rs/serde/1/serde/trait.Deserialize.html
[url-tracing]: https://docs.rs/tracing/latest/tracing
