//! Errors from validating an idempotency key, a principal, or a scope.

/// A boxed error.
pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The error returned when a key, a principal or a scope is invalid.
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

    /// The key is not visible ASCII, or contains a reserved separator.
    #[error("idempotency key must be visible ASCII without a reserved separator (':' or '/')")]
    InvalidKey,

    /// A scope segment is not visible ASCII, or contains a reserved separator.
    #[error("scope segment must be visible ASCII without a reserved separator (':' or '/')")]
    InvalidScope,

    /// The key is longer than its maximum, which is lower for a key bound to a principal.
    #[error("idempotency key exceeds {max} bytes (got {len})")]
    KeyTooLong {
        /// The length of the key in bytes.
        len: usize,
        /// The longest key accepted, in bytes.
        max: usize,
    },
}
