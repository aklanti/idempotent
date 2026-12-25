//! Request fingerprints and the strategies that compute them.

use std::hash::Hash;

use xxhash_rust::xxh3;

/// A hash of the request operation and body.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Fingerprint(u128);

impl Fingerprint {
    /// Creates a fingerprint from a precomputed 128-bit hash.
    pub const fn new(value: u128) -> Self {
        Self(value)
    }

    /// Returns the 128-bit hash.
    pub const fn get(self) -> u128 {
        self.0
    }
}

/// Encodes a value as fingerprint body bytes.
///
/// The bytes follow the value's `Hash` implementation. They change when the type's fields, their
/// order or their types change, and std does not keep them stable across compiler versions or
/// targets. A retry of a request cached before such a change gets a fingerprint mismatch.
///
/// # Examples
///
/// ```
/// use idempotent::fingerprint::body;
///
/// #[derive(Hash)]
/// struct Charge {
///     account: &'static str,
///     minor_units: i64,
/// }
///
/// let charge = Charge {
///     account: "account1",
///     minor_units: 250,
/// };
/// let restated = Charge {
///     account: "account_1",
///     minor_units: 251,
/// };
///
/// assert_eq!(body(&charge), body(&charge));
/// assert_ne!(body(&charge), body(&restated));
/// ```
#[must_use]
pub fn body<T: Hash + ?Sized>(value: &T) -> [u8; 16] {
    let mut hasher = xxh3::Xxh3::new();
    value.hash(&mut hasher);
    hasher.digest128().to_le_bytes()
}

/// Trait for computing request fingerprints.
pub trait FingerprintStrategy {
    /// Computes a fingerprint from the operation and the request body.
    fn compute(&self, operation: &str, body: &[u8]) -> Fingerprint;
}

/// Default strategy using xxHash3.
#[derive(Debug)]
pub struct DefaultFingerprintStrategy;

impl FingerprintStrategy for DefaultFingerprintStrategy {
    fn compute(&self, operation: &str, body: &[u8]) -> Fingerprint {
        let mut hasher = xxh3::Xxh3::new();

        hasher.update(&(operation.len() as u64).to_le_bytes());
        hasher.update(operation.as_bytes());
        hasher.update(body);
        Fingerprint(hasher.digest128())
    }
}

#[cfg(test)]
mod tests {
    use googletest::expect_that;
    use googletest::gtest;
    use googletest::matchers::eq;
    use googletest::matchers::not;

    use super::*;

    #[gtest]
    fn field_separation_prevents_collision() {
        let strat = DefaultFingerprintStrategy;
        let f1 = strat.compute("GET/ab", b"");
        let f2 = strat.compute("GET", b"/ab");
        expect_that!(f1, not(eq(f2)));
    }
}
