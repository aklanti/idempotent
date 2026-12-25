//! Response metadata as ordered name and value pairs.

use std::iter;
use std::slice;
use std::vec;

use bytes::Bytes;

/// Response metadata as ordered name/value pairs.
///
/// A name may repeat, as in HTTP headers and gRPC metadata.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Metadata(Vec<(String, Bytes)>);

impl Metadata {
    /// Creates empty metadata.
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    /// Appends a name/value pair, keeping any existing values for the name.
    pub fn append(&mut self, name: impl Into<String>, value: impl Into<Bytes>) {
        self.0.push((name.into(), value.into()));
    }

    /// Returns the number of name/value pairs.
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if there are no pairs.
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the first value with the given name.
    pub fn get(&self, name: &str) -> Option<&Bytes> {
        self.0.iter().find(|(n, _)| n == name).map(|(_, v)| v)
    }

    /// Returns an iterator over the name/value pairs in insertion order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Bytes)> {
        self.into_iter()
    }
}

impl Extend<(String, Bytes)> for Metadata {
    fn extend<T: IntoIterator<Item = (String, Bytes)>>(&mut self, iter: T) {
        self.0.extend(iter);
    }
}

impl FromIterator<(String, Bytes)> for Metadata {
    fn from_iter<T: IntoIterator<Item = (String, Bytes)>>(iter: T) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl IntoIterator for Metadata {
    type IntoIter = vec::IntoIter<(String, Bytes)>;
    type Item = (String, Bytes);

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a Metadata {
    type IntoIter =
        iter::Map<slice::Iter<'a, (String, Bytes)>, fn(&'a (String, Bytes)) -> Self::Item>;
    type Item = (&'a str, &'a Bytes);

    fn into_iter(self) -> Self::IntoIter {
        let pair: fn(&'a (String, Bytes)) -> Self::Item = |(name, value)| (name.as_str(), value);
        self.0.iter().map(pair)
    }
}
