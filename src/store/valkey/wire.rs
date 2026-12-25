use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use super::error::ValkeyError;
use crate::entry::CachedResponse;
use crate::entry::Completed;
use crate::entry::ExistingEntry;
use crate::entry::IdempotencyEntry;
use crate::entry::Processing;
use crate::fingerprint::Fingerprint;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireEntry {
    status: WireStatus,
    fingerprint: Fingerprint,
    ttl: Duration,
    response: Option<CachedResponse>,
}

impl WireEntry {
    /// Serializes the wire entry with a version byte prefix followed by the payload.
    pub fn to_bytes(&self) -> Result<Vec<u8>, ValkeyError> {
        let payload = postcard::to_allocvec(self)?;
        let mut buf = Vec::with_capacity(1 + payload.len());
        buf.push(WIRE_VERSION);
        buf.extend_from_slice(&payload);
        Ok(buf)
    }
}

impl From<&IdempotencyEntry<Processing>> for WireEntry {
    fn from(entry: &IdempotencyEntry<Processing>) -> Self {
        Self {
            status: WireStatus::Processing,
            fingerprint: entry.fingerprint,
            response: None,
            ttl: entry.ttl,
        }
    }
}

impl From<&IdempotencyEntry<Completed>> for WireEntry {
    fn from(entry: &IdempotencyEntry<Completed>) -> Self {
        Self {
            status: WireStatus::Complete,
            fingerprint: entry.fingerprint,
            response: Some(entry.response().clone()),
            ttl: entry.ttl,
        }
    }
}

/// The current wire version.
const WIRE_VERSION: u8 = WireVersion::V1 as u8;

impl TryFrom<&[u8]> for WireEntry {
    type Error = ValkeyError;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        let (&version, payload) = bytes
            .split_first()
            .ok_or_else(|| ValkeyError::Decode("empty wire data".into()))?;
        match version {
            WIRE_VERSION => Ok(postcard::from_bytes(payload)?),
            v => Err(ValkeyError::Decode(
                format!("unknown wire version: {v}").into(),
            )),
        }
    }
}

impl TryFrom<WireEntry> for ExistingEntry {
    type Error = ValkeyError;

    fn try_from(wire: WireEntry) -> Result<Self, ValkeyError> {
        match wire.status {
            WireStatus::Processing => {
                let entry = IdempotencyEntry::new(wire.fingerprint, wire.ttl);
                Ok(ExistingEntry::Processing(entry))
            }
            WireStatus::Complete => {
                let response = wire.response.ok_or_else(|| {
                    ValkeyError::Decode("completed entry missing response".into())
                })?;
                let entry =
                    IdempotencyEntry::new(wire.fingerprint, wire.ttl).complete(response, wire.ttl);
                Ok(ExistingEntry::Completed(entry))
            }
        }
    }
}

/// Entry state as persisted in the store.
///
/// It maps the idempotency entry typestate variants reconstructed in [`ExistingEntry`]
#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
enum WireStatus {
    Complete,
    Processing,
}

/// The schema version of the wire format.
///
/// Bump it when the bytes change. Deploy a decoder that reads both versions first, and drop the
/// old one once the longest completed TTL has passed.
#[derive(Debug, Copy, Clone)]
#[repr(u8)]
enum WireVersion {
    V1 = 1,
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::Metadata;

    #[test]
    fn to_bytes_keeps_version_1_layout() {
        let processing =
            IdempotencyEntry::new(Fingerprint::new(0x01ab_950a), Duration::from_secs(30));
        let mut metadata = Metadata::new();
        metadata.append("content-type", Bytes::from_static(b"text/plain"));
        let response = CachedResponse::new(201, metadata, Bytes::from_static(b"issued"));
        let completed = processing
            .clone()
            .complete(response, Duration::from_secs(86_400));

        let processing = WireEntry::from(&processing).to_bytes().expect("encode");
        let completed = WireEntry::from(&completed).to_bytes().expect("encode");

        assert_eq!(processing, b"\x01\x01\x8a\xaa\xae\x0d\x1e\x00\x00");
        assert_eq!(
            completed,
            b"\x01\x00\x8a\xaa\xae\x0d\x80\xa3\x05\x00\x01\xc9\x01\x01\x0ccontent-type\x0atext/plain\x06issued"
        );
    }
}
