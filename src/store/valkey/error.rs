use redis::RedisError;
use redis::RetryMethod;

/// Errors returned by [`ValkeyStore`](super::ValkeyStore) operations.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ValkeyError {
    /// The server did not run the command.
    #[error("the server rejected the command")]
    Command(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The stored entry could not be decoded.
    #[error("decode error")]
    Decode(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The key prefix is invalid.
    #[error("prefix {0:?} must be visible ASCII without a reserved separator (':' or '/')")]
    InvalidPrefix(String),
    /// The connection URL could not be parsed.
    #[error("invalid connection url")]
    InvalidUrl(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The server could not be reached, did not reply in time, or cannot serve the command now.
    #[error("the server is unavailable")]
    Unavailable(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl From<RedisError> for ValkeyError {
    fn from(error: RedisError) -> Self {
        match error.retry_method() {
            RetryMethod::NoRetry => Self::Command(Box::new(error)),
            _ => Self::Unavailable(Box::new(error)),
        }
    }
}

impl From<postcard::Error> for ValkeyError {
    fn from(error: postcard::Error) -> Self {
        Self::Decode(Box::new(error))
    }
}
