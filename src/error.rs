//! Errors from validating an idempotency key, a principal, or a scope.

/// The error returned by fallible idempotency operations.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The key is empty.
    #[error("idempotency key cannot be empty")]
    EmptyKey,

    /// The principal a key is bound to is empty.
    #[error("principal cannot be empty")]
    EmptyPrincipal,

    /// A derived-key scope segment is empty.
    #[error("scope segment cannot be empty")]
    EmptyScope,

    /// The key exceeds the 255-byte maximum.
    #[error("idempotency key exceeds 255 bytes (got {0})")]
    KeyTooLong(usize),

    /// The key is not visible ASCII, or contains a reserved separator.
    #[error("idempotency key must be visible ASCII without a reserved separator (':' or '/')")]
    InvalidKey,

    /// A scope segment is not visible ASCII, or contains a reserved separator.
    #[error("scope segment must be visible ASCII without a reserved separator (':' or '/')")]
    InvalidScope,
}
