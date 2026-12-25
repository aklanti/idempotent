//! Idempotency key type.

use std::borrow::Borrow;
use std::fmt;
use std::str::FromStr;

#[cfg(feature = "tracing")]
use xxhash_rust::xxh3;

use crate::Error;

/// A validated idempotency key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    /// The maximum length of an idempotency key, in bytes.
    const MAX_LEN: usize = u8::MAX as usize;
    /// Separates a store prefix from a key, so keys and prefixes cannot contain it.
    const PREFIX_SEPARATOR: char = ':';
    #[cfg(feature = "aws-lc-rs")]
    /// The length of a hashed principal, 128 bits in hex.
    const PRINCIPAL_LEN: usize = 32;
    #[cfg(feature = "aws-lc-rs")]
    /// Separates a principal from the key it owns. Only [`Self::with_principal`] writes it,
    /// since no key and no scope may contain it.
    const PRINCIPAL_SEPARATOR: char = ':';
    /// Separates a key from its scope, and is reserved in the same way.
    pub(crate) const SCOPE_SEPARATOR: char = '/';

    /// Creates an idempotency key, validating its length and character set.
    ///
    /// # Errors
    ///
    /// Returns an error if the key is empty, exceeds 255 bytes, or is not visible ASCII without
    /// a reserved separator (`:` or `/`).
    ///
    /// # Examples
    ///
    /// ```
    /// # use idempotent::IdempotencyKey;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let key = IdempotencyKey::try_new("xxxx")?;
    /// assert_eq!(key.as_str(), "xxxx");
    /// let result = IdempotencyKey::try_new("x".repeat(256));
    /// assert!(result.is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn try_new(value: impl Into<String>) -> Result<Self, Error> {
        let value = value.into();
        Self::validate(&value)?;
        Ok(Self(value))
    }

    /// Creates a key from a UUID, in its hyphenated form.
    #[cfg(feature = "uuid")]
    pub fn from_uuid(uuid: uuid::Uuid) -> Self {
        Self(uuid.into())
    }

    /// Validates the length and the character set of a key.
    fn validate(value: &str) -> Result<(), Error> {
        if value.is_empty() {
            return Err(Error::EmptyKey);
        }
        if value.len() > Self::MAX_LEN {
            return Err(Error::KeyTooLong {
                len: value.len(),
                max: Self::MAX_LEN,
            });
        }
        if value.chars().any(Self::is_reserved) {
            return Err(Error::InvalidKey);
        }
        Ok(())
    }

    /// Returns a digest that identifies the key in logs without revealing it.
    #[cfg(feature = "tracing")]
    pub(crate) fn digest(&self) -> KeyDigest {
        KeyDigest(xxh3::xxh3_64(self.0.as_bytes()))
    }

    /// Returns the idempotency key as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Creates a key scoped to a principal.
    ///
    /// Two principals sending the same key never share an entry.
    ///
    /// The principal is stored as an unkeyed SHA-256 hash, which also appears in the store's
    /// spans. Someone who can guess the principal can confirm it from the hash. For a phone
    /// number, an e-mail address or a sequential id, pass a keyed hash (HMAC) of it. Take the
    /// principal from authentication, never from the request's own claims. The hash takes 33 of
    /// the 255 bytes, which leaves the key 222.
    ///
    /// # Errors
    ///
    /// Returns an error if the principal is empty, the key is invalid, or the result exceeds 255
    /// bytes.
    ///
    /// # Examples
    ///
    /// ```
    /// # use idempotent::IdempotencyKey;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let alice = IdempotencyKey::with_principal("did:web:alice.example", "offer-8f21")?;
    /// let bob = IdempotencyKey::with_principal("did:web:bob.example", "offer-8f21")?;
    /// assert_ne!(alice, bob);
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "aws-lc-rs")]
    pub fn with_principal(
        principal: impl AsRef<str>,
        value: impl Into<String>,
    ) -> Result<Self, Error> {
        let principal = principal.as_ref();
        if principal.is_empty() {
            return Err(Error::EmptyPrincipal);
        }
        let Self(value) = Self::try_new(value)?;
        let max = Self::MAX_LEN - Self::PRINCIPAL_LEN - 1;
        if value.len() > max {
            return Err(Error::KeyTooLong {
                len: value.len(),
                max,
            });
        }

        let hash = principal_hash(principal);
        Ok(Self(format!(
            "{hash:032x}{}{value}",
            Self::PRINCIPAL_SEPARATOR
        )))
    }

    /// Derives a scoped child key for one sub-operation of this key.
    ///
    /// The derived key is `{self}/{scope}` and the derivation is deterministic.
    /// `(key, scope)` always yields the same scoped key, so each step is
    /// independently idempotent and replays on retry.
    ///
    /// # Errors
    ///
    /// Returns an error when the scope is empty, invalid or the key is too long.
    pub fn scoped(&self, scope: impl AsRef<str>) -> Result<Self, Error> {
        let scope = scope.as_ref();
        self.check_scope(scope)?;
        let mut derived = String::with_capacity(self.0.len() + 1 + scope.len());
        derived.push_str(&self.0);
        derived.push(Self::SCOPE_SEPARATOR);
        derived.push_str(scope);
        Ok(Self(derived))
    }

    /// Scopes the key like [`scoped`](Self::scoped), but consumes it.
    ///
    /// Use it for a cursor that advances through states, where the previous key must not be
    /// used again. On error the key is consumed. Use [`scoped`](Self::scoped) to keep the
    /// original when validation fails.
    ///
    /// # Errors
    ///
    /// Returns an error in the same cases as [`scoped`](Self::scoped).
    pub fn into_scoped(mut self, scope: impl AsRef<str>) -> Result<Self, Error> {
        let scope = scope.as_ref();
        self.check_scope(scope)?;
        self.0.reserve(1 + scope.len());
        self.0.push(Self::SCOPE_SEPARATOR);
        self.0.push_str(scope);
        Ok(self)
    }

    /// Validates a scope segment and the resulting length.
    fn check_scope(&self, scope: &str) -> Result<(), Error> {
        if scope.is_empty() {
            return Err(Error::EmptyScope);
        }
        if scope.chars().any(Self::is_reserved) {
            return Err(Error::InvalidScope);
        }
        let len = self.0.len() + 1 + scope.len();
        if len > Self::MAX_LEN {
            return Err(Error::KeyTooLong {
                len,
                max: Self::MAX_LEN,
            });
        }
        Ok(())
    }

    /// Returns `true` if the character may not appear in a key or a service-name prefix.
    pub(crate) const fn is_reserved(c: char) -> bool {
        !c.is_ascii_graphic() || c == Self::PREFIX_SEPARATOR || c == Self::SCOPE_SEPARATOR
    }
}

/// Returns the first 128 bits of the principal's SHA-256 digest.
#[cfg(feature = "aws-lc-rs")]
fn principal_hash(principal: &str) -> u128 {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, principal.as_bytes());
    leading_bits(digest.as_ref())
}

/// Returns the first 16 bytes of a digest as a big-endian number.
#[cfg(feature = "aws-lc-rs")]
fn leading_bits(digest: &[u8]) -> u128 {
    digest[..16]
        .iter()
        .fold(0, |bits, &byte| (bits << 8) | u128::from(byte))
}

/// Reads the key from a header.
///
/// A value that fails [`IdempotencyKey::try_new`] is an invalid key.
#[cfg(feature = "middleware")]
impl TryFrom<&http::HeaderValue> for IdempotencyKey {
    type Error = Error;

    fn try_from(value: &http::HeaderValue) -> Result<Self, Error> {
        value.to_str().map_err(|_| Error::InvalidKey)?.parse()
    }
}

impl FromStr for IdempotencyKey {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        Self::validate(value)?;
        Ok(Self(value.to_owned()))
    }
}

impl TryFrom<String> for IdempotencyKey {
    type Error = Error;

    fn try_from(value: String) -> Result<Self, Error> {
        Self::try_new(value)
    }
}

impl AsRef<str> for IdempotencyKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for IdempotencyKey {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl From<IdempotencyKey> for String {
    fn from(key: IdempotencyKey) -> Self {
        key.0
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A 64-bit digest of a key, shown as sixteen hex digits.
#[cfg(feature = "tracing")]
pub(crate) struct KeyDigest(u64);

#[cfg(feature = "tracing")]
impl fmt::Display for KeyDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use googletest::expect_that;
    use googletest::gtest;
    use googletest::matchers::anything;
    use googletest::matchers::eq;
    use googletest::matchers::err;
    use googletest::matchers::ok;
    use googletest::matchers::pat;

    use super::*;

    #[gtest]
    fn empty_key_is_rejected() {
        let result = IdempotencyKey::try_new("");
        expect_that!(result, err(pat!(Error::EmptyKey)));
    }

    #[gtest]
    fn key_exceeding_max_len_rejected() {
        let result = IdempotencyKey::try_new("x".repeat(u16::MAX as usize));
        expect_that!(result, err(pat!(Error::KeyTooLong { .. })));
    }

    #[gtest]
    fn key_with_reserved_character_is_rejected() {
        expect_that!(
            IdempotencyKey::try_new("tenant:key"),
            err(pat!(Error::InvalidKey))
        );
        expect_that!(
            IdempotencyKey::try_new("offer/8f21"),
            err(pat!(Error::InvalidKey))
        );
        expect_that!(
            IdempotencyKey::try_new("offer\n8f21"),
            err(pat!(Error::InvalidKey))
        );
        expect_that!(
            IdempotencyKey::try_new("offre-\u{e9}t\u{e9}"),
            err(pat!(Error::InvalidKey))
        );
    }

    #[cfg(feature = "uuid")]
    #[gtest]
    fn from_uuid_keeps_hyphenated_form() {
        let uuid = uuid::Uuid::from_u128(0x0190_8f21_7c3a_7b6e_9d4f_2a5c_6e8b_1d37);

        let key = IdempotencyKey::from_uuid(uuid);

        assert_eq!(key.as_str(), "01908f21-7c3a-7b6e-9d4f-2a5c6e8b1d37");
    }

    #[cfg(feature = "aws-lc-rs")]
    #[gtest]
    fn principal_is_hashed_above_the_key() {
        let alice = IdempotencyKey::with_principal("did:web:alice.example", "cred-offer-123")
            .expect("a DID is a principal");
        let again = IdempotencyKey::with_principal("did:web:alice.example", "cred-offer-123")
            .expect("a DID is a principal");
        let bob = IdempotencyKey::with_principal("did:web:bob.example", "cred-offer-123")
            .expect("a DID is a principal");

        assert_eq!(alice, again);
        assert_ne!(alice, bob);
        assert!(alice.as_str().ends_with(":cred-offer-123"));
        assert_eq!(alice.as_str().len(), 32 + 1 + "cred-offer-123".len());
    }

    #[cfg(feature = "aws-lc-rs")]
    #[gtest]
    fn principal_hash_matches_known_answer() {
        let key = IdempotencyKey::with_principal("did:web:acme.example", "offer-8f21")
            .expect("a DID is a principal");
        assert_eq!(key.as_str(), "73764ed6347954f003b30fbd3596df4d:offer-8f21");
    }

    #[cfg(feature = "aws-lc-rs")]
    #[gtest]
    fn principal_leaves_the_key_222_bytes() {
        let longest = IdempotencyKey::with_principal("tenant", "k".repeat(222));
        let too_long = IdempotencyKey::with_principal("tenant", "k".repeat(223));

        expect_that!(longest, ok(anything()));
        expect_that!(too_long, err(eq(&Error::KeyTooLong { len: 223, max: 222 })));
    }

    #[cfg(feature = "aws-lc-rs")]
    #[gtest]
    fn empty_principal_is_rejected() {
        let result = IdempotencyKey::with_principal("", "cred-offer-123");
        expect_that!(result, err(pat!(Error::EmptyPrincipal)));
    }

    #[cfg(feature = "aws-lc-rs")]
    #[gtest]
    fn principal_path_cannot_be_forged_from_a_key_or_a_scope() {
        let owned = IdempotencyKey::with_principal("tenant", "cred-offer-123").expect("valid");
        let (hash, _) = owned.as_str().split_once(':').expect("a principal path");

        // Neither a client key nor a step may contain the separator a principal path uses.
        expect_that!(
            IdempotencyKey::try_new(format!("{hash}:cred-offer-123")),
            err(pat!(Error::InvalidKey))
        );
        let plain = IdempotencyKey::try_new(hash).expect("valid key");
        expect_that!(
            plain.scoped(":cred-offer-123"),
            err(pat!(Error::InvalidScope))
        );
        assert_ne!(plain.scoped("cred-offer-123").expect("valid scope"), owned);
    }
}
